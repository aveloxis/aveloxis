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

// Whole-branch review of 0.29.315-0.29.320, round 2, H-1 and H-2: the
// settings walk follows a local's first value only. A plain reassignment
// (n = .., at any depth: a loop body, an ext { } block, a closure, the
// body of a braceless if) and a write the walk does not model (mods -= ..,
// mods.remove(..), removeAll, retainAll, <<: gEval.suspect) left the
// earlier value in the walk's names, and that stale value reached a
// custom build-file name (project(':a').buildFileName = n,
// rootProject.buildFileName = n, "${s}.gradle") or the project set the
// children loop names files for. 0.29.320 stored the stale file's rows,
// with versions, as a project's build file (a/a.gradle where Gradle reads
// a/z.gradle), or an invented project's (c/c.gradle for a c Gradle never
// includes). Settings that may change a value the walk holds are now
// untrusted, so a custom build-file name falls back to 0.29.316's answer
// (the operator's decision of 2026-12-10, dropUntrustedNames). The
// expectations below are readerdump's answers of 0.29.316 (the H-1/H-2
// cases) and of 0.29.320 where it already equals Gradle (the followed
// forms). A non-named build is not changed (H-5, the project set of
// default files, is pre-existing: summary/43). Since round 3 of the review
// of 0.29.315 to 0.29.321 (L-1), a file a custom name of untrusted settings
// named (other than build.gradle, build.gradle.kts) is claimed as a failed
// manifest ("FAIL"), so the rows an earlier collection stored for it are
// kept; what is read is still 0.29.316's. Since round 4 of the review of
// 0.29.315 to 0.29.322 (Q-1), only a file 0.29.316's own names gave (a
// decided project(':x').buildFileName) is claimed: a children loop's or a
// root's name, which 0.29.316 did not follow, claims nothing ("-"), and
// "FAIL" is errGradleNameUntrusted only (Q-6: any other failure differs).

// wb2hCase is one fixture: the settings, the project files (wb2hProject),
// a gradle.properties other than libv=1.0, and each build script's answer:
// "-" not claimed, "FAIL" failed, otherwise its rows, sorted.
type wb2hCase struct {
	name, settingsFile, settings, props string
	projects                            []string
	want                                map[string]string
}

// wb2hProject is the reviewer's project file (r2-H/gen1.py, P and PK).
func wb2hProject(rel string) string {
	if strings.HasSuffix(rel, ".kts") {
		return "plugins { java }\nrepositories { maven { url = uri(\"file:///fx/m2\") } }\ndependencies { implementation(\"com.example:lib:1.0\"); implementation(\"com.example:other:\" + property(\"libv\")) }\n// " + rel + "\n"
	}
	return "plugins { id 'java' }\nrepositories { maven { url 'file:///fx/m2' } }\ndependencies { implementation 'com.example:lib:1.0'; implementation \"com.example:other:${libv}\" }\n// " + rel + "\n"
}

// wb2hAnswers reads every build script of the fixture as readerdump does
// (one walk, the paths in order, development dependencies on).
func wb2hAnswers(t *testing.T, c wb2hCase) map[string]string {
	t.Helper()
	files := map[string]string{c.settingsFile: c.settings, "gradle.properties": "libv=1.0\n"}
	if c.props != "" {
		files["gradle.properties"] = c.props
	}
	for _, p := range c.projects {
		files[p] = wb2hProject(p)
	}
	root := writeTree(t, files)
	rels := append([]string(nil), c.projects...)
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
			// Any other failure is a different answer (round 4 of the review
			// of 0.29.315 to 0.29.322, Q-6: a build failed whole on every
			// distrust passed as "FAIL").
			got[rel] = "BROKEN: " + d.Failure.Error()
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

func wb2hCheck(t *testing.T, cases []wb2hCase) {
	t.Helper()
	for _, c := range cases {
		got := wb2hAnswers(t, c)
		for rel, want := range c.want {
			if got[rel] != want {
				t.Errorf("%s %s: %q; want %q", c.name, rel, got[rel], want)
			}
		}
	}
}

// H-1: a local reassigned plainly before a build-file name reads it.
func TestWB2HReassignedSettingsLocalGivesTheOldReleasesAnswer(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "H50_lit_bfn_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'a.gradle'\nn = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "H51_lit_bfn_loop_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'a.gradle'\n['x'].each { n = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 did not follow a root's name: round 4, Q-1); Gradle 9.9.3 evaluates a/build.gradle, other.gradle.
		{name: "H55_rootname_var_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'main.gradle'\nn = 'other.gradle'\nrootProject.buildFileName = n\ninclude 'a'\n",
			projects: []string{"main.gradle", "other.gradle", "a/build.gradle"},
			want:     map[string]string{"a/build.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "main.gradle": "-", "other.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 did not follow a root's name: round 4, Q-1); Gradle 9.9.3 evaluates a/build.gradle, other.gradle.
		{name: "H66_rootname_loop_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'main.gradle'\n['x'].each { n = 'other.gradle' }\nrootProject.buildFileName = n\ninclude 'a'\n",
			projects: []string{"main.gradle", "other.gradle", "a/build.gradle"},
			want:     map[string]string{"a/build.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "main.gradle": "-", "other.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "H68_interp_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef s = 'a'\ns = 'z'\ninclude 'a'\nproject(':a').buildFileName = \"${s}.gradle\"\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/a.kts.gradle, b/build.gradle.
		{name: "H69_children_lit_reassign_var", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a','b'\ndef suffix = '.gradle'\nsuffix = '.kts.gradle'\nproject(':a').buildFileName = 'a' + suffix\n",
			projects: []string{"a/a.gradle", "a/a.kts.gradle", "b/build.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/a.kts.gradle": "-", "b/build.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "X2_map_entry_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef v = [f: 'a.gradle']\nv.f = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = v.f\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "X3_prop_binding_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\nbn = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = bn\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			props:    "libv=1.0\nbn=a.gradle\n",
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "X5_closure_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef n = 'a.gradle'\nfile('.').with { n = 'z.gradle' }\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "X8_computed_ext_write", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef k = 'n'\next.n = 'a.gradle'\next[\"${k}\"] = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "X12_param_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\n['a.gradle'].each { n -> n = 'z.gradle'\n project(':a').buildFileName = n }\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "X13_it_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\n['a.gradle'].each { it = 'z.gradle'\n project(':a').buildFileName = it }\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
		// want 0.29.316's answer, the named file claimed as failed (round 3, L-1); Gradle 9.9.3 evaluates a/z.gradle.
		{name: "X14_ext_block_base_entry", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next { v = [:] }\next.v.f = 'a.gradle'\nv.f = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = v.f\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "a/z.gradle": "-"}},
	})
}

// H-2: a list or local changed before an include or the children loop
// reads it.
func TestWB2HChangedSettingsListGivesTheOldReleasesAnswer(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "H23_remove_then_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a','b','c']\nmods.remove('c')\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle", "c/build.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/build.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "c/c.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle, c/c.gradle.
		{name: "H24_ltlt_then_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a','b']\nmods << 'c'\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle", "c/build.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/build.gradle": "com.example:lib:/value_not_read com.example:other:/value_not_read", "c/c.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "H25_minuseq_if_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a','b','c']\nif (!hasProperty('withC')) mods -= 'c'\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		// want 0.29.316's answer; Gradle 9.9.3 evaluates a/a.gradle.kts, b/b.gradle.kts.
		{name: "H28_kt_mutable_remove_children", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval mods = mutableListOf(\"a\",\"b\",\"c\")\nmods.remove(\"c\")\nmods.forEach { include(it) }\nrootProject.children.forEach { it.buildFileName = \"${it.name}.gradle.kts\" }\n",
			projects: []string{"a/a.gradle.kts", "b/b.gradle.kts", "c/c.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "-", "b/b.gradle.kts": "-", "c/c.gradle.kts": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle.
		{name: "H36_reassign_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a','b']\nmods = ['a']\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "H38_removeAll_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a','b','c']\nmods.removeAll { it == 'c' }\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "H40_minus_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a','b','c']\nmods = mods - 'c'\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "H49_prop_list_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a','b','c']\nmods.retainAll(['a','b'])\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle.
		{name: "H53_include_var_reassign_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef m = 'c'\nm = 'a'\ninclude m\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "c/c.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle.kts.
		{name: "H54_kt_var_reassign_children", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nvar m = \"c\"\nm = \"a\"\ninclude(m)\nrootProject.children.forEach { it.buildFileName = \"${it.name}.gradle.kts\" }\n",
			projects: []string{"a/a.gradle.kts", "c/c.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "-", "c/c.gradle.kts": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "H64_ext_block_reassign_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.mods = ['a','b','c']\next { mods = ['a','b'] }\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "b/b.gradle": "-", "c/c.gradle": "-"}},
		// want 0.29.316's answer, no file claimed (0.29.316 named none of them: round 4, Q-1); Gradle 9.9.3 evaluates a/a.gradle.
		{name: "X6_braceless_if_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef m = 'c'\nif (!hasProperty('nope')) m = 'a'\ninclude m\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "c/c.gradle": "-"}},
	})
}

// What must still work: the children loop with no change of a value
// (Spring Framework's form), ext and gradle.ext reassignments (followed),
// a plain assignment to a name the walk does not hold (a repository's url),
// a held name only read.
func TestWB2HFollowedSettingsFormsStillReadNamedFiles(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "H20_loop_then_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\n['a','b'].each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "a/build.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/build.gradle": "com.example:lib:/not_a_project com.example:other:/not_a_project", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "c/c.gradle": "-"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/a.gradle, b/build.gradle.
		{name: "H22_children_between_loops", settingsFile: "settings.gradle", settings: "rootProject.name='p'\n['a'].each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n['b'].each { include it }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "a/build.gradle", "b/build.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/build.gradle": "com.example:lib:/not_a_project com.example:other:/not_a_project", "b/b.gradle": "-", "b/build.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/a.gradle.kts, b/b.gradle.kts.
		{name: "H27_kt_children", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nlistOf(\"a\",\"b\").forEach { include(it) }\nrootProject.children.forEach { it.buildFileName = \"${it.name}.gradle.kts\" }\n",
			projects: []string{"a/a.gradle.kts", "b/b.gradle.kts", "a/build.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "com.example:lib:1.0/", "a/build.gradle.kts": "com.example:lib:/not_a_project", "b/b.gradle.kts": "com.example:lib:1.0/"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "H47_ext_list_reassign_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.mods = ['a','b','c']\next.mods = ['a','b']\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "c/c.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "c/c.gradle": "-"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/z.gradle.
		{name: "H67_gext_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ngradle.ext.n = 'a.gradle'\ngradle.ext.n = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = gradle.ext.n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/z.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/z.gradle.kts.
		{name: "H65_kt_extra_reassign", settingsFile: "settings.gradle.kts", settings: "rootProject.name=\"p\"\nval n by extra(\"a.gradle.kts\")\ninclude(\"a\")\nproject(\":a\").buildFileName = \"z.gradle.kts\"\n",
			projects: []string{"a/a.gradle.kts", "a/z.gradle.kts"},
			want:     map[string]string{"a/a.gradle.kts": "-", "a/z.gradle.kts": "com.example:lib:1.0/"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/z.gradle.
		{name: "X1_ext_bfn_reassign", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.n = 'a.gradle'\next.n = 'z.gradle'\ninclude 'a'\nproject(':a').buildFileName = n\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/z.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "X4_unrelated_plain_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndependencyResolutionManagement { repositories { maven { url = 'file:///fx/m2' } } }\ninclude 'a', 'b'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "a/build.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/build.gradle": "com.example:lib:/not_a_project com.example:other:/not_a_project", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		// want 0.29.320's answer, Gradle's (a held local only read, never written); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "X7_ext_block_held_children", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef mods = ['a','b']\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\ndef other = 'x'\nother.trim()\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "a/build.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/build.gradle": "com.example:lib:/not_a_project com.example:other:/not_a_project", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "X9_param_shadows_held", settingsFile: "settings.gradle", settings: "rootProject.name='p'\next.p = 'x'\ninclude 'a', 'b'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "a/build.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/build.gradle": "com.example:lib:/not_a_project com.example:other:/not_a_project", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		// want 0.29.320's answer (a's include is under a condition the walk does not decide, so a is withheld honestly; b as Gradle); Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "X10_held_compared", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef flag = 'a'\nif (flag == 'a') { include 'a' }\ninclude 'b'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "a/build.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/build.gradle": "com.example:lib:/value_not_read com.example:other:/value_not_read", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
		// want 0.29.320's answer, Gradle's; Gradle 9.9.3 evaluates a/a.gradle, b/b.gradle.
		{name: "X11_held_matched", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ndef flag = 'a'\nassert !(flag =~ 'zz')\ninclude 'a', 'b'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "a/build.gradle"},
			want:     map[string]string{"a/a.gradle": "com.example:lib:1.0/ com.example:other:1.0/", "a/build.gradle": "com.example:lib:/not_a_project com.example:other:/not_a_project", "b/b.gradle": "com.example:lib:1.0/ com.example:other:1.0/"}},
	})
	// Spring Framework's settings (the D-1 fixture): unchanged.
	root := writeTree(t, d1Tree())
	for rel, want := range map[string]string{"a/a.gradle": "g:a-named:1.0/", "b/b.gradle": "g:b-named:1.0/", "b/build.gradle": "g:b-default:/not_a_project"} {
		if _, rows := d1Read(t, root, rel); rows != want {
			t.Errorf("spring %s: %q; want %q", rel, rows, want)
		}
	}
}
