// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// A project's build file with a name the settings give it (buildFileName),
// 0.29.317: the G0 lab's fourth run found 519 rows (20.5%) in such files
// never read, because the walk offered the reader only build.gradle and
// build.gradle.kts. The expectations are Gradle 9.9.3's
// (summary/_g0lab/oracle-fixtures/0317-plugins-positional-custom.json):
//
//	custom-groovy:  a/a.gradle g:a:1.0   a/b/build.gradle g:b-default:1.0
//	                c/c.gradle g:c:1.0   late/build.gradle g:late-default:1.0
//	custom-it:      a/a.gradle g:a:1.0
//	custom-kts:     a/a.gradle.kts g:a:1.0
//
// rootProject.children are the root's DIRECT children when the loop runs:
// a grandchild (a:b) and a project included after the loop (late) keep the
// default name, and a file of the default's directory under another name is
// no build file.
func gradleDep(n string) string {
	return "apply plugin: 'java'\ndependencies { implementation 'g:" + n + ":1.0' }\n"
}

func customRead(t *testing.T, files map[string]string, rel string) (claimed bool, kind, rows string) {
	t.Helper()
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	var out []string
	for _, x := range d.Deps {
		out = append(out, x.Name+":"+x.Version+"/"+x.VersionReason)
	}
	switch {
	case d.Failure != nil && errors.Is(d.Failure, errGradleNameUntrusted):
		out = append(out, "FAILED")
	case d.Failure != nil:
		// Any other failure is its own answer (round 4 of the review of
		// 0.29.315 to 0.29.322, Q-6: a build failed whole passed as the
		// untrusted name's claim).
		out = append(out, "FAILED: "+d.Failure.Error())
	}
	return d.Claimed, d.Kind, strings.Join(out, " ")
}

func TestCustomBuildFileNamesAreReadAsGradleDoes(t *testing.T) {
	groovy := map[string]string{
		"settings.gradle": "include 'a', 'a:b', 'c'\nrootProject.children.each { project ->\n    project.buildFileName = \"${project.name}.gradle\"\n}\ninclude 'late'\n",
		"build.gradle":    "",
		"a/a.gradle":      gradleDep("a"), "a/build.gradle": gradleDep("a-default"),
		"a/b/build.gradle": gradleDep("b-default"), "a/b/b.gradle": gradleDep("b"),
		"c/c.gradle":       gradleDep("c"),
		"late/late.gradle": gradleDep("late"), "late/build.gradle": gradleDep("late-default"),
	}
	for _, c := range []struct {
		rel, kind, rows string
		claimed         bool
	}{
		{"a/a.gradle", "build.gradle", "g:a:1.0/", true},
		{"c/c.gradle", "build.gradle", "g:c:1.0/", true},
		{"a/b/build.gradle", "build.gradle", "g:b-default:1.0/", true},
		{"late/build.gradle", "build.gradle", "g:late-default:1.0/", true},
		// No build file: the grandchild keeps the default name, and late
		// was included after the loop. Not claimed: a manifest of nothing.
		{"a/b/b.gradle", "", "", false},
		{"late/late.gradle", "", "", false},
	} {
		claimed, kind, rows := customRead(t, groovy, c.rel)
		if claimed != c.claimed || kind != c.kind || rows != c.rows {
			t.Errorf("%s: claimed %v kind %q rows %q; want %v %q %q", c.rel, claimed, kind, rows, c.claimed, c.kind, c.rows)
		}
	}

	it := map[string]string{
		"settings.gradle": "include 'a'\nrootProject.children.each { it.buildFileName = \"${it.name}.gradle\" }\n",
		"a/a.gradle":      gradleDep("a"),
	}
	if claimed, kind, rows := customRead(t, it, "a/a.gradle"); !claimed || kind != "build.gradle" || rows != "g:a:1.0/" {
		t.Errorf("it: claimed %v kind %q rows %q", claimed, kind, rows)
	}

	kts := map[string]string{
		"settings.gradle.kts": "include(\"a\")\nrootProject.children.forEach { it.buildFileName = \"${it.name}.gradle.kts\" }\n",
		"a/a.gradle.kts":      "plugins { java }\ndependencies { implementation(\"g:a:1.0\") }\n",
	}
	if claimed, kind, rows := customRead(t, kts, "a/a.gradle.kts"); !claimed || kind != "build.gradle.kts" || rows != "g:a:1.0/" {
		t.Errorf("kts: claimed %v kind %q rows %q", claimed, kind, rows)
	}

	// A literal name of any form: the settings say it, so it is read.
	literal := map[string]string{
		"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'module.gradle'\n",
		"a/module.gradle": gradleDep("a"),
	}
	if claimed, kind, rows := customRead(t, literal, "a/module.gradle"); !claimed || kind != "build.gradle" || rows != "g:a:1.0/" {
		t.Errorf("literal: claimed %v kind %q rows %q", claimed, kind, rows)
	}
}

// Settings the reader does not evaluate (a loop over the children doing
// more than name their files): which file is a project's is not known, and
// no file is taken for one (round 1's <dir>/<dir>.gradle fallback was
// taken out in round 2 of the review). A script applied with apply from,
// the settings: never claimed.
func TestCustomBuildFileUnderSettingsNotEvaluated(t *testing.T) {
	files := map[string]string{
		"settings.gradle":    "include 'a'\nrootProject.children.each { p ->\n    p.buildFileName = \"${p.name}.gradle\"\n    println p\n}\n",
		"build.gradle":       "apply from: 'gradle/deps.gradle'\n",
		"gradle/deps.gradle": gradleDep("script"),
		"a/a.gradle":         gradleDep("a"),
		"a/other.gradle":     gradleDep("other"),
	}
	for _, rel := range []string{"a/a.gradle", "a/other.gradle", "gradle/deps.gradle", "settings.gradle"} {
		if claimed, _, rows := customRead(t, files, rel); claimed {
			t.Errorf("%s: claimed with rows %q; the settings name no file the reader read", rel, rows)
		}
	}
}

// No buildFileName at all: a file named after its directory is no build
// file (Gradle reads a/build.gradle, or none), and is not claimed.
func TestDirectoryNamedScriptIsNoBuildFileWithoutSettingsNamingIt(t *testing.T) {
	files := map[string]string{
		"settings.gradle": "include 'a'\n",
		"a/a.gradle":      gradleDep("a"),
	}
	if claimed, _, rows := customRead(t, files, "a/a.gradle"); claimed {
		t.Errorf("claimed with rows %q", rows)
	}
}

// The walk's answer from the path, for a file too large to read
// (Walk.DeclaredKind): the same claim Read makes, the settings decide it.
func TestWalkDeclaredKindClaimsANamedBuildFile(t *testing.T) {
	root := writeTree(t, map[string]string{
		"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'a.gradle'\n",
		"a/a.gradle":      gradleDep("a"),
		"b/b.gradle":      gradleDep("b"),
	})
	w := NewWalk(root, nil)
	defer w.Close()
	if kind, claimed := w.DeclaredKind(filepath.Join(root, "a", "a.gradle"), Options{}); !claimed || kind != "build.gradle" {
		t.Errorf("a/a.gradle: (%q, %v)", kind, claimed)
	}
	// No evaluation made yet: b/b.gradle has Gradle's own form, and is
	// claimed from its path (a file too large to read is then recorded as a
	// manifest that was not read; review of 0.29.317, F1). Once the build is
	// evaluated (a/a.gradle read), its answer stands: b is no project.
	if _, claimed := w.DeclaredKind(filepath.Join(root, "b", "b.gradle"), Options{}); !claimed {
		t.Errorf("b/b.gradle before any evaluation: not claimed; want claimed by its form")
	}
	w.Read(filepath.Join(root, "a", "a.gradle"), Options{})
	if kind, claimed := w.DeclaredKind(filepath.Join(root, "b", "b.gradle"), Options{}); claimed {
		t.Errorf("b/b.gradle after the build's evaluation: claimed as %q", kind)
	}
	// And the roster's names as before.
	if kind, claimed := w.DeclaredKind(filepath.Join(root, "package.json"), Options{}); !claimed || kind != "package.json" {
		t.Errorf("package.json: (%q, %v)", kind, claimed)
	}
}

// Review of 0.29.317, F2 (a regression): under settings the reader does not
// evaluate for a reason that has nothing to do with build-file names (a
// scan of the directories), the <dir>/<dir>.gradle form claimed a script
// plugin the root applies (quality/quality.gradle), and its dependencies
// were stored a second time under a path that is no manifest. Gradle 9.9.3
// (the reviewer's fixture b2-script-unknown): build.gradle g:q:1.0 and
// g:root:1.0, m/build.gradle g:m:1.0, nothing under quality/. The form is
// taken only where the settings name build files in a way the reader did
// not read.
func TestDirectoryNamedScriptIsNotClaimedWhenTheSettingsNameNoBuildFile(t *testing.T) {
	files := map[string]string{
		"settings.gradle":        "file('.').eachDir { d -> if (new File(d, 'build.gradle').exists()) include d.name }\n",
		"build.gradle":           "apply plugin: 'java'\napply from: 'quality/quality.gradle'\ndependencies { implementation 'g:root:1.0' }\n",
		"quality/quality.gradle": "dependencies { implementation 'g:q:1.0' }\n",
		"m/build.gradle":         gradleDep("m"),
	}
	if claimed, _, rows := customRead(t, files, "quality/quality.gradle"); claimed {
		t.Errorf("quality/quality.gradle claimed with rows %q; Gradle reads it as the root's applied script only", rows)
	}
}

// Review of 0.29.317, F3 (a regression in large trees): asking whether each
// unclaimed .gradle file is a build file walked every ancestor for settings
// files, per file, with nothing kept: thousands of scripts deep in a build
// spent the walk's work bound, and a build file read after them was
// refused. The reviewer's shape: 9,000 scripts some thirty directories
// deep, then an ordinary build file, which must still be read.
func TestManyDeepScriptsDoNotSpendTheBoundOfTheBuildFilesAfterThem(t *testing.T) {
	files := map[string]string{
		"settings.gradle":     "include 'zz:app'\n",
		"zz/app/build.gradle": gradleDep("app"),
	}
	deep := ""
	for d := 0; d < 30; d++ {
		deep += fmt.Sprintf("d%d/", d)
	}
	for i := 0; i < 9000; i++ {
		files[fmt.Sprintf("%sx%d/s%d.gradle", deep, i%300, i)] = "ext.x = 1\n"
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	var paths []string
	for rel := range files {
		paths = append(paths, rel)
	}
	sort.Strings(paths)
	for _, rel := range paths {
		if rel == "zz/app/build.gradle" {
			continue
		}
		w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	}
	d := w.Read(filepath.Join(root, "zz", "app", "build.gradle"), Options{})
	if d.Failure != nil || len(d.Deps) != 1 || d.Deps[0].Version != "1.0" {
		t.Fatalf("zz/app/build.gradle after 9,000 scripts: deps %+v failure %v; want g:app 1.0", d.Deps, d.Failure)
	}
	// And a directory with no settings above it starts no evaluation of its
	// own for the question (5,000 such directories made 5,001).
	w2 := NewWalk(writeTree(t, func() map[string]string {
		m := map[string]string{}
		for i := 0; i < 2000; i++ {
			m[fmt.Sprintf("n%d/n%d.gradle", i, i)] = "ext.x = 1\n"
		}
		return m
	}()), nil)
	defer w2.Close()
	for i := 0; i < 2000; i++ {
		w2.Read(filepath.Join(w2.gradle.root, fmt.Sprintf("n%d", i), fmt.Sprintf("n%d.gradle", i)), Options{})
	}
	if n := len(w2.gradle.evals); n > 1 {
		t.Errorf("%d evaluations for 2,000 scripts with no settings above them; want none started for the question", n)
	}
}

// Review of 0.29.317, F1 (a regression): the walk's answer for a file too
// large to read must not read it. Walk.DeclaredKind evaluated the build to
// answer, and the evaluation tokenized the very file (561 MB in process; in
// the real child, the whole pass stopped). The answer for a file too large
// to read is taken from its path and an evaluation already made, never a
// new one.
func TestWalkDeclaredKindStartsNoEvaluation(t *testing.T) {
	root := writeTree(t, map[string]string{
		"settings.gradle":  "include 'core'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
		"core/core.gradle": gradleDep("core"),
	})
	w := NewWalk(root, nil)
	defer w.Close()
	if kind, claimed := w.DeclaredKind(filepath.Join(root, "core", "core.gradle"), Options{}); !claimed || kind != "build.gradle" {
		t.Errorf("core/core.gradle: (%q, %v); want claimed as build.gradle from its path", kind, claimed)
	}
	if n := len(w.gradle.evals); n != 0 {
		t.Errorf("DeclaredKind started %d evaluations; want none", n)
	}
}

// Review of 0.29.317, round 2. The <dir>/<dir>.gradle fallback needed a
// narrowing in round 1 and two more in round 2 (R2-1: the children loop
// counted read over children not known; R2-1b: settings never walked), so
// it is taken out (manifest-readers.md: an exception that keeps needing
// narrowing is removed): a file is a build file only when the settings
// evaluation names it, as in 0.29.316 for every other file. Settings the
// reader does not evaluate leave such files unread, as before 0.29.317 (a
// known difference, docs/architecture/analysis.md).
// R2-4: a literal rootProject.buildFileName names the root's build file
// (Gradle 9.9.3: main.gradle g:main:1.0).
func TestCustomBuildFileRoundTwo(t *testing.T) {
	unknownChildren := map[string]string{
		"settings.gradle": "def mods = new File(settingsDir, 'mods.txt').readLines()\nmods.each { include it }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
		"mods.txt":        "a\n",
		"a/a.gradle":      gradleDep("a"),
	}
	if claimed, _, rows := customRead(t, unknownChildren, "a/a.gradle"); claimed {
		t.Errorf("children not known: a/a.gradle claimed with rows %q; want unread, as before 0.29.317", rows)
	}
	root := map[string]string{
		"settings.gradle": "rootProject.buildFileName = 'main.gradle'\ninclude 'a'\n",
		"main.gradle":     gradleDep("main"),
		"a/build.gradle":  gradleDep("a"),
	}
	if claimed, kind, rows := customRead(t, root, "main.gradle"); !claimed || kind != "build.gradle" || rows != "g:main:1.0/" {
		t.Errorf("rootProject.buildFileName: claimed %v kind %q rows %q", claimed, kind, rows)
	}
}

// Rounds 3 and 4 of the review (custom names), against Gradle 9.9.3 (the
// reviewers' fixtures l9, l12, q1, p1, p2, p4). A child the settings
// rename keeps build.gradle, but the loop over the children names its file
// by its new name, which the reader does not follow: the loop does not name
// it, and a stray file of the old name is never read as its build file.
// Round 3 marked such projects' files "not known"; round 4 found that it
// withheld right rows (a read-only loop, setName, a literal loop name, a
// local named name) and it is taken out: only the renamed flag stays.
// (An unreadable buildFileName, and setBuildFileName, leave the default
// build.gradle read as the project's, as before 0.29.317: a documented
// known difference.)
func TestCustomBuildFileRoundThree(t *testing.T) {
	for _, c := range []struct {
		name  string
		files map[string]string
		rel   string
		want  string // the rows; "-" not claimed
	}{
		{"a renamed child (l9)", map[string]string{"settings.gradle": "include 'a'\nproject(':a').name = 'zz'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			"a/a.gradle": gradleDep("wrong"), "a/zz.gradle": gradleDep("a")}, "a/a.gradle", "-"},
		{"children renamed by a loop (l12)", map[string]string{"settings.gradle": "include 'a'\nrootProject.children.each { it.name = 'x-' + it.name }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			"a/a.gradle": gradleDep("wrong"), "a/x-a.gradle": gradleDep("a")}, "a/a.gradle", "-"},
		{"a read-only loop (q1)", map[string]string{"settings.gradle": "include 'a'\nrootProject.children.each { project -> println \"configuring ${project.name}\" }\n",
			"a/build.gradle": gradleDep("a")}, "a/build.gradle", "g:a:1.0/"},
		{"setName keeps build.gradle (p1)", map[string]string{"settings.gradle": "include 'a'\nproject(':a').setName('zz')\n",
			"a/build.gradle": gradleDep("a")}, "a/build.gradle", "g:a:1.0/"},
		{"a literal loop name for a renamed child (p2)", map[string]string{"settings.gradle": "include 'a'\nproject(':a').name = 'zz'\nrootProject.children.each { it.buildFileName = 'build.gradle' }\n",
			"a/build.gradle": gradleDep("a")}, "a/build.gradle", "g:a:1.0/"},
		{"a local named name (p4)", map[string]string{"settings.gradle": "include 'a'\nrootProject.children.each { def name = it.name; println name }\n",
			"a/build.gradle": gradleDep("a")}, "a/build.gradle", "g:a:1.0/"},
		// The same, before Spring's loop: each decides whether the loop
		// names the child's file (each mutated in the round-4 proofs).
		{"a read-only loop, then the loop", map[string]string{"settings.gradle": "include 'a'\nrootProject.children.each { project -> println project.name }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			"a/a.gradle": gradleDep("a")}, "a/a.gradle", "-"}, // round 7: any other name opts out (a lost gain)
		{"a local named name, then the loop", map[string]string{"settings.gradle": "include 'a'\nrootProject.children.each { def name = it.name; println name }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			"a/a.gradle": gradleDep("a")}, "a/a.gradle", "-"}, // round 7: any other name opts out (a lost gain)
		{"setName, then the loop", map[string]string{"settings.gradle": "include 'a'\nproject(':a').setName('zz')\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
			"a/a.gradle": gradleDep("wrong"), "a/zz.gradle": gradleDep("a")}, "a/a.gradle", "-"},
		{"a literal loop name for a renamed child (p3)", map[string]string{"settings.gradle": "include 'a'\nproject(':a').name = 'zz'\nrootProject.children.each { it.buildFileName = 'custom.gradle' }\n",
			"a/custom.gradle": gradleDep("a")}, "a/custom.gradle", "-"}, // round 10: both loops opt out on a rename (a lost gain)
	} {
		claimed, _, rows := customRead(t, c.files, c.rel)
		got := rows
		if !claimed {
			got = "-"
		}
		if got != c.want {
			t.Errorf("%s: %s %q; want %q", c.name, c.rel, got, c.want)
		}
	}
}

// Round 3 of the review, R3-3: in a process with a read bound (the child
// that reads a clone), a file too large to read is claimed by the build's
// evaluation, as Read claims it, which no longer reads past the bound: a
// named build file of any form is recorded, not left out.
func TestWalkDeclaredKindUnderAReadBoundAsksTheEvaluation(t *testing.T) {
	restore := SetReadBound(func(string, int64) int64 { return 1 << 30 })
	defer restore()
	root := writeTree(t, map[string]string{
		"settings.gradle":      "include 'app'\nproject(':app').buildFileName = 'app-build.gradle'\n",
		"app/app-build.gradle": gradleDep("app"),
	})
	w := NewWalk(root, nil)
	defer w.Close()
	if kind, claimed := w.DeclaredKind(filepath.Join(root, "app", "app-build.gradle"), Options{}); !claimed || kind != "build.gradle" {
		t.Errorf("app/app-build.gradle under a read bound: (%q, %v); want claimed", kind, claimed)
	}
}

// Round 3 of the review, R3-4: a file refused by the memory left (the read
// bound) is said as such, not as larger than a build file may be.
func TestATooLargeGradleFileSaysWhichLimit(t *testing.T) {
	if got := gradleTooLargeWhy(&ManifestTooLargeError{Size: 1 << 20, Max: 4096}); !strings.Contains(got, "manifest_read_memory_mb") {
		t.Errorf("refused by the read bound: %q", got)
	}
	if got := gradleTooLargeWhy(&ManifestTooLargeError{Size: MaxBuildFileBytes + 1, Max: MaxBuildFileBytes}); !strings.Contains(got, "MaxBuildFileBytes") {
		t.Errorf("refused by the cap: %q", got)
	}
}

// Round 5 of the review, R5-1 (custom names), against Gradle 9.9.3 (the
// reviewer's fixtures f1, f2, f6, f8): a rename the reader does not
// attribute to a project (findProject(..).name, Kotlin's ?.name, a local
// holding the project, a for loop) comes before Spring's loop, so Gradle
// names the file by the new name. Opt-out: any rename before the loop keeps
// every child on its default name, and a stray old-name file is never read.
// rootProject.name and a repository's name = are no renames.
func TestCustomBuildFileRoundFive(t *testing.T) {
	loop := "rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	for name, settings := range map[string]string{
		"findProject": "include 'a'\nfindProject(':a').name = 'zz'\n" + loop,
		"a local":     "include 'a'\ndef pa = project(':a'); pa.name = 'zz'\n" + loop,
		"a for loop":  "include 'a'\nfor (c in rootProject.children) { c.name = 'x-' + c.name }\n" + loop,
		"with":        "include 'a'\nproject(':a').with { name = 'zz' }\n" + loop,
	} {
		files := map[string]string{"settings.gradle": settings, "a/a.gradle": gradleDep("wrong"), "a/zz.gradle": gradleDep("a"), "a/x-a.gradle": gradleDep("a")}
		if claimed, _, rows := customRead(t, files, "a/a.gradle"); claimed {
			t.Errorf("%s: a/a.gradle claimed with %q; Gradle reads the new name's file", name, rows)
		}
	}
	kts := map[string]string{"settings.gradle.kts": "include(\"a\")\nfindProject(\":a\")?.name = \"zz\"\nrootProject.children.forEach { it.buildFileName = \"${it.name}.gradle.kts\" }\n",
		"a/a.gradle.kts": "plugins { java }\ndependencies { implementation(\"g:wrong:1.0\") }\n"}
	if claimed, _, rows := customRead(t, kts, "a/a.gradle.kts"); claimed {
		t.Errorf("Kotlin findProject(..)?.name: a/a.gradle.kts claimed with %q", rows)
	}
	// No rename: rootProject.name and a repository's name leave the loop
	// naming every child (Spring Framework's settings set rootProject.name).
	// (Round 7: a repository's name = opts out too, a lost gain only.)
	plain := map[string]string{"settings.gradle": "rootProject.name = 'spring'\ninclude 'a'\n" + loop,
		"a/a.gradle": gradleDep("a")}
	if claimed, _, rows := customRead(t, plain, "a/a.gradle"); !claimed || rows != "g:a:1.0/" {
		t.Errorf("rootProject.name and a repository name: claimed %v rows %q; want g:a:1.0", claimed, rows)
	}
}

// Round 6 of the review (custom names), against Gradle 9.9.3 (the
// reviewer's fixtures n02, n03, n10, p03, p04, p07, p19). A rename anywhere
// in the settings (a block, a subscript, a method the settings call before
// the loop) keeps every child on its default name (R6-1). The root's own
// name, an ext property named name, a repository's or an included build's
// name rename no child (R6-2).
func TestCustomBuildFileRoundSix(t *testing.T) {
	loop := "rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	for name, settings := range map[string]string{
		"in dependencyResolutionManagement": "include 'a'\ndependencyResolutionManagement { findProject(':a').name = 'zz' }\n" + loop,
		"a subscript":                       "include 'a'\nfindProject(':a')['name'] = 'zz'\n" + loop,
		"a method called before the loop":   "include 'a'\nren()\n" + loop + "def ren() { findProject(':a').name = 'zz' }\n",
	} {
		files := map[string]string{"settings.gradle": settings, "a/a.gradle": gradleDep("wrong"), "a/zz.gradle": gradleDep("a")}
		if claimed, _, rows := customRead(t, files, "a/a.gradle"); claimed {
			t.Errorf("%s: a/a.gradle claimed with %q; Gradle reads a/zz.gradle", name, rows)
		}
	}
	// Round 7 made the rule blanket (any other mention of name opts out):
	// these rename no child and give up the new reading only (Gradle reads
	// a/a.gradle; the reader, as 0.29.316, reads none of it).
	for name, settings := range map[string]string{
		"a repository's name in the settings' buildscript": "buildscript { repositories { maven { name = 'm'; url 'https://x' } } }\ninclude 'a'\n" + loop,
		"gradle.ext.name":          "gradle.ext.name = 'x'\ninclude 'a'\n" + loop,
		"an included build's name": "includeBuild('lib') { name = 'libx' }\ninclude 'a'\n" + loop,
		"rootProject.setName":      "rootProject.setName('x')\ninclude 'a'\n" + loop,
	} {
		files := map[string]string{"settings.gradle": settings, "a/a.gradle": gradleDep("a")}
		if claimed, _, rows := customRead(t, files, "a/a.gradle"); claimed {
			t.Errorf("%s: claimed with %q; the blanket rule opts out", name, rows)
		}
	}
}

// Round 7 of the review (custom names F1 to F5), against Gradle 9.9.3 (the
// reviewer's fixtures c2, b01, b03, b05, n01): the rename rule needed a
// narrowing in five rounds, so it is blanket. Any mention of name other than
// rootProject.name = (a word, a segment, a quoted 'name'), and any apply in
// the settings, opts the ${p.name} loop out, in one pass, whatever the
// syntax: a stray old-name file is never read.
func TestCustomBuildFileRoundSeven(t *testing.T) {
	loop := "rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	for name, c := range map[string]struct{ settings, extra string }{
		"includeBuild without parentheses, a rename in an if (F1)": {"includeBuild 'lib'\ninclude 'a'\nif (file('a/zz.gradle').exists()) { findProject(':a')?.name = 'zz' }\n" + loop, ""},
		"a rename in an applied script (F3)":                       {"include 'a'\napply from: 'gradle/names.gradle'\n" + loop, "findProject(':a').name = 'zz'\n"},
		"a quoted property (F5)":                                   {"include 'a'\nfindProject(':a').\"name\" = 'zz'\n" + loop, ""},
	} {
		files := map[string]string{"settings.gradle": c.settings, "a/a.gradle": gradleDep("wrong"), "a/zz.gradle": gradleDep("a"), "lib/settings.gradle": ""}
		if c.extra != "" {
			files["gradle/names.gradle"] = c.extra
		}
		if claimed, _, rows := customRead(t, files, "a/a.gradle"); claimed {
			t.Errorf("%s: a/a.gradle claimed with %q; Gradle reads a/zz.gradle", name, rows)
		}
	}
	// F2: one pass, whatever the settings hold (128K includeBuild lines and
	// two loops took 20 s in round 6).
	var b strings.Builder
	for i := 0; i < 128000; i++ {
		b.WriteString("includeBuild 'x'\n")
	}
	b.WriteString("include 'a'\n" + loop + loop)
	start := time.Now()
	customRead(t, map[string]string{"settings.gradle": b.String(), "a/a.gradle": gradleDep("a")}, "a/a.gradle")
	// Wall time is judged only without the race detector, whose slowdown is
	// not uniform (race_on_test.go); CI's non-race manifest step and the
	// weekly manifest-speed job judge it (fullFormTests, 0.29.332).
	if d := time.Since(start); !raceEnabled && d > 10*time.Second {
		t.Errorf("a settings file of 128K includeBuild lines and two loops took %v", d)
	}
}

// Round 8 of the review (custom names R8-1), against Gradle 9.9.3 (the
// reviewer's fixtures e01, e03, e07, f01): a build-file name or a project
// directory set anywhere outside the ${p.name} loop's own body, in a form
// the evaluator does not read, moves the child's file: any buildFileName or
// projectDir mention outside the loop opts it out (blanket, as the rename
// rule), so the stray loop-named file is never read.
func TestCustomBuildFileRoundEight(t *testing.T) {
	loop := "rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	for name, settings := range map[string]string{
		"findProject(..).buildFileName after the loop": "include 'a'\n" + loop + "findProject(':a').buildFileName = 'zz.gradle'\n",
		"setBuildFileName through a local":             "include 'a'\n" + loop + "def pa = findProject(':a')\npa.setBuildFileName('zz.gradle')\n",
		"an unread projectDir before the loop":         "include 'a'\nfindProject(':a')?.projectDir = file('zz')\n" + loop,
	} {
		files := map[string]string{"settings.gradle": settings, "a/a.gradle": gradleDep("wrong"), "a/zz.gradle": gradleDep("a"), "zz/a.gradle": gradleDep("a")}
		if claimed, _, rows := customRead(t, files, "a/a.gradle"); claimed {
			t.Errorf("%s: a/a.gradle claimed with %q; Gradle reads another file", name, rows)
		}
	}
}

// Round 9 of the review (custom names R9-1, R9-2), against Gradle 9.9.3 (the
// reviewer's fixtures h01, h02, j01, j03): the opt-out is a whole return to
// 0.29.316 (every direct child on the default build-file name, a name the
// evaluator read before the loop dropped: Gradle's loop overwrites it), and
// a loop naming every child one literal file opts out on a build-file name
// or project directory set outside it, as the ${p.name} loop does.
func TestCustomBuildFileRoundNine(t *testing.T) {
	loop := "rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	literal := "rootProject.children.each { it.buildFileName = 'module.gradle' }\n"
	// failed: the stray is claimed as a failed manifest with no rows, as a
	// file a custom name of untrusted settings named is (round 3 of the
	// review of 0.29.315 to 0.29.321, L-1). Not h01's: the name the
	// evaluator read before the loop, which the loop overwrites, is stale
	// and no longer claimed (round 5 of the review of 0.29.315 to 0.29.323,
	// R-8; Gradle 9.9.3 reads a/a.gradle).
	for name, c := range map[string]struct {
		settings, stray string
		failed          bool
	}{
		"a read name before the template loop (h01)":     {"include 'a'\nproject(':a').buildFileName = 'x.gradle'\n" + loop, "a/x.gradle", false},
		"a literal loop, then the template loop (h02)":   {"include 'a'\n" + "rootProject.children.each { it.buildFileName = 'x.gradle' }\n" + loop, "a/x.gradle", false},
		"an unread name after a literal loop (j01)":      {"include 'a'\n" + literal + "findProject(':a')?.buildFileName = 'x.gradle'\n", "a/module.gradle", false},
		"an unread directory after a literal loop (j03)": {"include 'a'\n" + literal + "findProject(':a')?.projectDir = file('zz')\n", "a/module.gradle", false},
	} {
		files := map[string]string{"settings.gradle": c.settings, c.stray: gradleDep("wrong"), "a/a.gradle": gradleDep("a"), "a/x.gradle": gradleDep("wrong"), "zz/module.gradle": gradleDep("a")}
		if c.stray == "a/module.gradle" {
			files["a/x.gradle"] = gradleDep("a")
		}
		if claimed, _, rows := customRead(t, files, c.stray); claimed && !(c.failed && rows == "FAILED") || c.failed && !claimed {
			t.Errorf("%s: %s claimed %v with %q; Gradle does not read it (failed: %v)", name, c.stray, claimed, rows, c.failed)
		}
	}
	// A literal loop alone still names every child's file.
	files := map[string]string{"settings.gradle": "include 'a'\n" + literal, "a/module.gradle": gradleDep("a")}
	if claimed, _, rows := customRead(t, files, "a/module.gradle"); !claimed || rows != "g:a:1.0/" {
		t.Errorf("a literal loop alone: claimed %v rows %q; Gradle reads a/module.gradle", claimed, rows)
	}
}

// Round 10 of the review (custom names R10-1, R10-2), against Gradle 9.9.3
// (the reviewer's fixtures k01, m01, m04, k03, k05): the opt-out is the
// path a loop the reader does not recognise takes (0.29.316's: the loop is
// a statement not read, the children's files withheld), never a guessed
// default file; and both loop forms opt out on the same condition (any
// name mention, any apply, a build-file name or directory outside the
// loop). A file Gradle does not read is never read with versions.
func TestCustomBuildFileRoundTen(t *testing.T) {
	loop := "rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	literal := "rootProject.children.each { it.buildFileName = 'module.gradle' }\n"
	// (k03, k05: no name before the loop, so the default a/build.gradle
	// is read as 0.29.316 reads it; the stray module.gradle is not.)
	for name, c := range map[string]struct {
		settings string
		extra    map[string]string
	}{
		"an earlier read name, then the template loop (k01)": {"include 'a'\nproject(':a').buildFileName = 'x.gradle'\n" + loop, nil},
		"an earlier read name, then a literal loop (m01)":    {"include 'a'\nproject(':a').buildFileName = 'x.gradle'\n" + literal, nil},
		"a script applied after a literal loop (k03)":        {"include 'a'\n" + literal + "apply from: 'gradle/names.gradle'\n", map[string]string{"gradle/names.gradle": "findProject(':a').buildFileName = 'x.gradle'\n"}},
		"a Kotlin script applied after a literal loop (k05)": {"include(\"a\")\nrootProject.children.forEach { it.buildFileName = \"module.gradle\" }\napply(from = \"gradle/names.gradle.kts\")\n", map[string]string{"gradle/names.gradle.kts": "findProject(\":a\")!!.buildFileName = \"x.gradle\"\n"}},
	} {
		sf := "settings.gradle"
		if strings.Contains(c.settings, "include(") {
			sf = "settings.gradle.kts"
		}
		files := map[string]string{sf: c.settings, "a/build.gradle": gradleDep("wrongbg"), "a/module.gradle": gradleDep("wrong"), "a/a.gradle": gradleDep("a"), "a/x.gradle": gradleDep("xx")}
		for k, v := range c.extra {
			files[k] = v
		}
		check := []string{"a/module.gradle"}
		if c.extra == nil {
			check = append(check, "a/build.gradle", "a/x.gradle")
		}
		for _, rel := range check {
			if claimed, _, rows := customRead(t, files, rel); claimed && strings.Contains(rows, ":1.0/") {
				t.Errorf("%s: %s read with versions %q; Gradle does not read it", name, rel, rows)
			}
		}
	}
}

// Round 11 of the review (custom names R11-1): a child named before the
// loop under the opt-out has no build file, and nothing of it reaches the
// file system: round 10's "\x00" name was stat'ed, refused (EINVAL), and
// counted as an unread file, so every build file of the build failed (the
// root's and a sibling's, which 0.29.316 read).
func TestCustomBuildFileRoundEleven(t *testing.T) {
	loop := "rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n"
	for _, sf := range []string{"settings.gradle", "settings.gradle.kts"} {
		settings := "include 'a', 'b'\nproject(':a').buildFileName = 'a.gradle'\n" + loop
		if sf == "settings.gradle.kts" {
			settings = "include(\"a\", \"b\")\nproject(\":a\").buildFileName = \"a.gradle\"\nrootProject.children.forEach { it.buildFileName = \"${it.name}.gradle\" }\n"
		}
		files := map[string]string{sf: settings, "build.gradle": gradleDep("root"), "b/build.gradle": gradleDep("bdef"), "a/a.gradle": gradleDep("a")}
		if claimed, _, rows := customRead(t, files, "build.gradle"); !claimed || rows != "g:root:1.0/" {
			t.Errorf("%s: the root's build.gradle: claimed %v rows %q; want g:root:1.0/ (no failure)", sf, claimed, rows)
		}
		if _, _, rows := customRead(t, files, "b/build.gradle"); strings.Contains(rows, "FAILED") {
			t.Errorf("%s: a sibling's build.gradle failed", sf)
		}
	}
}

// Round 12 of the review (custom names R12-1, R12-2, R12-3), against Gradle
// 9.9.3 (the reviewer's fixtures u01, u02, p01, p02, p03, p04, p06, q07): a
// build-file name the settings give is trusted only when the settings did
// nothing to their projects the reader does not follow (unknownAll stays
// unset) and hold no apply and no return; otherwise no name they gave is
// any file's (blanket, as the loop's rule: a later change the reader does
// not follow, of any form, read the earlier name's file with versions).
func TestCustomBuildFileRoundTwelve(t *testing.T) {
	pre := "include 'a'\nproject(':a').buildFileName = 'x.gradle'\n"
	for name, c := range map[string]struct{ settings, extra string }{
		"a concatenated loop (u01)":         {pre + "rootProject.children.each { p -> p.buildFileName = p.name + '.gradle' }\n", ""},
		"a two-statement loop body (u02)":   {pre + "rootProject.children.each { p -> println p; p.buildFileName = \"${p.name}.gradle\" }\n", ""},
		"a loop in an undecided if (p01)":   {pre + "if (!file('nope').exists()) { rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" } }\n", ""},
		"a rename in an undecided if (p02)": {pre + "if (!file('nope').exists()) { project(':a').buildFileName = 'y.gradle' }\n", ""},
		"findProject (p03)":                 {pre + "findProject(':a').buildFileName = 'y.gradle'\n", ""},
		"setBuildFileName (p04)":            {pre + "project(':a').setBuildFileName('y.gradle')\n", ""},
		"an applied script (p06)":           {pre + "apply from: 'more.gradle'\n", "project(':a').buildFileName = 'y.gradle'\n"},
	} {
		files := map[string]string{"settings.gradle": c.settings, "a/x.gradle": gradleDep("ax"), "a/a.gradle": gradleDep("anamed"), "a/y.gradle": gradleDep("ay")}
		if c.extra != "" {
			files["more.gradle"] = c.extra
		}
		if claimed, _, rows := customRead(t, files, "a/x.gradle"); claimed && strings.Contains(rows, ":1.0/") {
			t.Errorf("%s: a/x.gradle read with %q; Gradle reads another file", name, rows)
		}
	}
	// A return before the loop (q07): the loop is never run, so its names
	// are none (Gradle reads a/build.gradle; the reader withholds it).
	files := map[string]string{"settings.gradle": "include 'a'\nif (true) return\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n", "a/a.gradle": gradleDep("anamed"), "a/build.gradle": gradleDep("abg")}
	if claimed, _, rows := customRead(t, files, "a/a.gradle"); claimed && strings.Contains(rows, ":1.0/") {
		t.Errorf("a return before the loop: a/a.gradle read with %q; Gradle reads a/build.gradle", rows)
	}
	// Clean settings keep the reading: a literal name the reader evaluates.
	clean := map[string]string{"settings.gradle": pre, "a/x.gradle": gradleDep("ax")}
	if claimed, _, rows := customRead(t, clean, "a/x.gradle"); !claimed || rows != "g:ax:1.0/" {
		t.Errorf("a literal name alone: claimed %v rows %q; Gradle reads a/x.gradle", claimed, rows)
	}
}

// Round 12's rule keeps clean settings' reading: a directory and a
// build-file name the evaluator applies (a project's, the root's), and an
// apply in settings that name no file changes no other file's rows
// (freemarker's settings apply a repositories script).
func TestCustomBuildFileRoundTwelveKeeps(t *testing.T) {
	files := map[string]string{"settings.gradle": "include 'a'\nproject(':a').projectDir = file('zz')\nproject(':a').buildFileName = 'x.gradle'\n", "zz/x.gradle": gradleDep("zx")}
	if claimed, _, rows := customRead(t, files, "zz/x.gradle"); !claimed || rows != "g:zx:1.0/" {
		t.Errorf("projectDir and buildFileName: claimed %v rows %q; Gradle reads zz/x.gradle", claimed, rows)
	}
	files = map[string]string{"settings.gradle": "rootProject.projectDir = file('main')\nrootProject.buildFileName = 'r.gradle'\n", "main/r.gradle": gradleDep("root")}
	if claimed, _, rows := customRead(t, files, "main/r.gradle"); !claimed || rows != "g:root:1.0/" {
		t.Errorf("the root's projectDir and buildFileName: claimed %v rows %q; Gradle reads main/r.gradle", claimed, rows)
	}
	files = map[string]string{"settings.gradle.kts": "apply(from = \"gradle/repos.gradle.kts\")\ninclude(\"a\")\n", "gradle/repos.gradle.kts": "",
		"a/build.gradle": gradleDep("a"), "buildSrc/build.gradle.kts": "repositories { mavenCentral() }\ndependencies { implementation(\"g:bs:1.0\") }\n"}
	for rel, want := range map[string]string{"a/build.gradle": "g:a:1.0/", "buildSrc/build.gradle.kts": "g:bs:1.0/"} {
		if _, _, rows := customRead(t, files, rel); rows != want {
			t.Errorf("an apply and no name: %s rows %q; want %q", rel, rows, want)
		}
	}
}

// Round 13 of the review (custom names R13-1 to R13-3), against Gradle 9.9.3
// (the reviewer's fixtures v02, v03, and the cost probe): consume finds a
// statement's mentions by binary search and charges them (an applied
// statement run N times over F mentions cost N*F uncharged: 126 s for one
// build); a later run of an applied statement the reader cannot decide
// leaves no earlier name trusted; and a name dropped as untrusted that is
// a default name is the default again (0.29.316 read it).
func TestCustomBuildFileRoundThirteen(t *testing.T) {
	files := map[string]string{"settings.gradle": "include 'a'\n['x.gradle', System.getenv('NOPE') ?: 'y.gradle'].each { n -> project(':a').buildFileName = n }\n",
		"a/x.gradle": gradleDep("ax"), "a/y.gradle": gradleDep("ay")}
	if claimed, _, rows := customRead(t, files, "a/x.gradle"); claimed && strings.Contains(rows, ":1.0/") {
		t.Errorf("a later undecided run: a/x.gradle read with %q; Gradle reads a/y.gradle", rows)
	}
	files = map[string]string{"settings.gradle": "['main.gradle', System.getenv('NOPE') ?: 'other.gradle'].each { n -> rootProject.buildFileName = n }\n",
		"main.gradle": gradleDep("rootmain"), "other.gradle": gradleDep("rootother")}
	if claimed, _, rows := customRead(t, files, "main.gradle"); claimed && strings.Contains(rows, ":1.0/") {
		t.Errorf("a later undecided run of the root's name: main.gradle read with %q; Gradle reads other.gradle", rows)
	}
	files = map[string]string{"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'build.gradle.kts'\napply from: 'more.gradle'\n", "more.gradle": "",
		"a/build.gradle.kts": "plugins { java }\ndependencies { implementation(\"g:akts:1.0\") }\n"}
	// (Round 15: untrusted settings are read as 0.29.316 read them; a
	// project(':x').buildFileName name stays, so this reads as Gradle and
	// 0.29.316 do.)
	if _, _, rows := customRead(t, files, "a/build.gradle.kts"); rows != "g:akts:1.0/" {
		t.Errorf("a default name under an apply: a/build.gradle.kts rows %q; Gradle (and 0.29.316) read g:akts:1.0", rows)
	}
	// R13-1: consume over F mentions, called N times for one statement
	// each, is O(log F + hits) per call and charged, not O(F) uncharged.
	e := &gEval{limit: gradleEvalWorkMax}
	sv := &gSettingsEval{e: e, renameScan: -1}
	for k := 0; k < 200000; k++ {
		sv.fileNames = append(sv.fileNames, 2*k)
	}
	start := time.Now()
	before := e.work
	for n := 0; n < 20000; n++ {
		sv.consume(2*n, 2*n+1)
	}
	// Wall time only without the race detector (see TestCustomBuildFileRoundSeven).
	if d := time.Since(start); !raceEnabled && d > 2*time.Second {
		t.Errorf("20K consume calls over 200K mentions took %v", d)
	}
	if e.work-before < 20000 {
		t.Errorf("consume charged %d for 20K calls; each call is charged", e.work-before)
	}
}

// Round 14 of the review (R14-1), against Gradle 9.9.3 (the reviewer's
// fixtures y04, y01, x07): a default name the settings give (the root's, the
// loop's literal) is no more trusted than any other: under the blanket, or
// past an undecided later run, it is withheld; keeping it read
// build.gradle.kts where Gradle reads build.gradle or other.gradle.
func TestCustomBuildFileRoundFourteen(t *testing.T) {
	kts := "plugins { java }\ndependencies { implementation(\"g:kts:1.0\") }\n"
	for name, c := range map[string]struct {
		files map[string]string
		rel   string
	}{
		"the root's default name, then an apply (y04)": {map[string]string{"settings.gradle": "rootProject.buildFileName = 'build.gradle.kts'\napply from: 's2.gradle'\n", "s2.gradle": "rootProject.buildFileName = 'build.gradle'\n",
			"build.gradle": gradleDep("rootbg"), "build.gradle.kts": kts}, "build.gradle.kts"},
		"a return, then the loop's default name (y01)": {map[string]string{"settings.gradle": "include 'a'\nif (true) return\nrootProject.children.each { it.buildFileName = 'build.gradle.kts' }\n",
			"a/build.gradle": gradleDep("abg"), "a/build.gradle.kts": kts}, "a/build.gradle.kts"},
		"the root's default name, then an undecided run (x07)": {map[string]string{"settings.gradle": "['build.gradle.kts', System.getenv('NOPE') ?: 'other.gradle'].each { rootProject.buildFileName = it }\n",
			"build.gradle": gradleDep("rootbg"), "build.gradle.kts": kts, "other.gradle": gradleDep("other")}, "build.gradle.kts"},
	} {
		if claimed, _, rows := customRead(t, c.files, c.rel); claimed && strings.Contains(rows, ":1.0/") {
			t.Errorf("%s: %s read with %q; Gradle reads another file", name, c.rel, rows)
		}
	}
}

// Round 15 of the review (F1, F2), against Gradle 9.9.3 (the reviewer's
// fixtures k05, k13): settings the reader does not trust are read as
// 0.29.316 read them. A name project(':x').buildFileName gave stays the
// project's script (its subprojects ext, apply from and plugins still
// reach its children) though its file is not offered as a manifest; a name
// 0.29.316 did not know (the root's, a loop's) is the default again. An
// "unknown file" (rounds 10 to 14) skipped the project's script, and its
// children were read with versions Gradle does not give them.
func TestCustomBuildFileRoundFifteen(t *testing.T) {
	child := "plugins { id 'java' }\ndependencies { implementation \"g:lib:$libv\" }\n"
	for name, c := range map[string]struct {
		files map[string]string
		rel   string
	}{
		"the root's default name and an apply (k05)": {map[string]string{
			"settings.gradle": "include 'a'\nrootProject.buildFileName = 'build.gradle'\napply from: 'more.gradle'\n", "more.gradle": "",
			"gradle.properties": "libv=1.0\n", "build.gradle": "subprojects { ext.libv = '2.0' }\n", "a/build.gradle": child}, "a/build.gradle"},
		"a project's custom name and an apply (k13)": {map[string]string{
			"settings.gradle": "include 'a', 'a:b'\nproject(':a').buildFileName = 'a.gradle'\napply from: 'more.gradle'\n", "more.gradle": "",
			"gradle.properties": "libv=1.0\n", "a/a.gradle": "subprojects { ext.libv = '2.0' }\n", "a/b/build.gradle": child}, "a/b/build.gradle"},
	} {
		if _, _, rows := customRead(t, c.files, c.rel); strings.Contains(rows, "g:lib:1.0/") {
			t.Errorf("%s: %s rows %q; Gradle (and 0.29.316) give g:lib:2.0", name, c.rel, rows)
		}
	}
	// The untrusted project's own named file is not offered (0.29.316 never
	// offered it).
	files := map[string]string{"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'x.gradle'\nfindProject(':a').buildFileName = 'y.gradle'\n",
		"a/x.gradle": gradleDep("ax"), "a/y.gradle": gradleDep("ay")}
	if claimed, _, rows := customRead(t, files, "a/x.gradle"); claimed && strings.Contains(rows, ":1.0/") {
		t.Errorf("an untrusted name: a/x.gradle read with %q", rows)
	}
}

// Round 16 of the review (R16-1, R16-4), against Gradle 9.9.3 (the
// reviewer's fixtures l01, l07, l09); operator decision 2026-12-10: settings
// the reader does not trust are read exactly as 0.29.316 read them. A root's
// or a loop's name, custom or default, is the default again (round 15 kept
// an untrusted custom root script running: when the statement the reader
// does not follow did move the name, the children took that script's
// values, 3.0 where Gradle and 0.29.316 give 2.0); a decided assignment
// after an undecided one is the project's again; './build.gradle' is a
// default name.
func TestCustomBuildFileRoundSixteen(t *testing.T) {
	child := "plugins { id 'java' }\ndependencies { implementation \"g:lib:$libv\" }\n"
	files := map[string]string{
		"settings.gradle":   "include 'a'\nrootProject.buildFileName = 'main.gradle'\nif (System.getenv('NO_SUCH_VAR_X') == null) { rootProject.buildFileName = 'build.gradle' }\n",
		"gradle.properties": "libv=1.0\n", "main.gradle": "subprojects { ext.libv = '3.0' }\n",
		"build.gradle": "subprojects { ext.libv = '2.0' }\n", "a/build.gradle": child}
	if _, _, rows := customRead(t, files, "a/build.gradle"); rows != "g:lib:2.0/" {
		t.Errorf("an untrusted root name (l01): a/build.gradle rows %q; Gradle (and 0.29.316) give g:lib:2.0", rows)
	}
	files = map[string]string{"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'x.gradle'\nif (System.getenv('NO_SUCH_VAR_X') == null) { project(':a').buildFileName = 'y.gradle' }\nproject(':a').buildFileName = 'build.gradle'\n",
		"a/build.gradle": gradleDep("abg"), "a/x.gradle": gradleDep("ax"), "a/y.gradle": gradleDep("ay")}
	if _, _, rows := customRead(t, files, "a/build.gradle"); rows != "g:abg:1.0/" {
		t.Errorf("a decided name after an undecided one (l07): a/build.gradle rows %q; Gradle (and 0.29.316) give g:abg:1.0", rows)
	}
	// A loop after an undecided project(':a') name: 0.29.316's model kept
	// x.gradle, which is not offered.
	files = map[string]string{"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'x.gradle'\nif (System.getenv('NO_SUCH_VAR_X') == null) { project(':a').buildFileName = 'y.gradle' }\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
		"a/a.gradle": gradleDep("a"), "a/x.gradle": gradleDep("ax"), "a/y.gradle": gradleDep("ay")}
	if claimed, _, rows := customRead(t, files, "a/x.gradle"); claimed && strings.Contains(rows, ":1.0/") {
		t.Errorf("the loop after an undecided name: a/x.gradle read with %q", rows)
	}
	files = map[string]string{"settings.gradle": "include 'a'\nproject(':a').buildFileName = './build.gradle'\napply from: 'more.gradle'\n", "more.gradle": "",
		"a/build.gradle": gradleDep("abg")}
	if _, _, rows := customRead(t, files, "a/build.gradle"); rows != "g:abg:1.0/" {
		t.Errorf("'./build.gradle' under an apply (l09): a/build.gradle rows %q; Gradle (and 0.29.316) give g:abg:1.0", rows)
	}
}

// A project(':x').buildFileName default name under untrusted settings stays
// (0.29.316 read it): with both default files present, the named one is
// the project's (Gradle and 0.29.316 read build.gradle.kts, not
// build.gradle).
func TestCustomBuildFileRoundFifteenProjectDefault(t *testing.T) {
	files := map[string]string{"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'build.gradle.kts'\napply from: 'more.gradle'\n", "more.gradle": "",
		"a/build.gradle": gradleDep("abg"), "a/build.gradle.kts": "plugins { java }\ndependencies { implementation(\"g:akts:1.0\") }\n"}
	if _, _, rows := customRead(t, files, "a/build.gradle.kts"); rows != "g:akts:1.0/" {
		t.Errorf("a/build.gradle.kts rows %q; Gradle (and 0.29.316) read g:akts:1.0", rows)
	}
	if _, _, rows := customRead(t, files, "a/build.gradle"); strings.Contains(rows, ":1.0/") {
		t.Errorf("a/build.gradle rows %q; it is not the project's file", rows)
	}
}

// Round 17 of the review (R17-1), against Gradle 9.9.3 (the reviewer's
// fixtures m01, m04, and round 16's l10): under strict 0.29.316 parity a
// name is custom by the file it names, as 0.29.316 offered exactly the
// default-named files: 'gradle/build.gradle' and '../b/build.gradle' are
// read (Gradle and 0.29.316 read them), not withheld.
func TestCustomBuildFileRoundSeventeen(t *testing.T) {
	for name, c := range map[string]struct {
		files     map[string]string
		rel, want string
	}{
		"gradle/build.gradle under an apply (m01)": {map[string]string{"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'gradle/build.gradle'\napply from: 'more.gradle'\n", "more.gradle": "",
			"a/gradle/build.gradle": gradleDep("a")}, "a/gradle/build.gradle", "g:a:1.0/"},
		"Kotlin gradle/build.gradle.kts under an apply (m04)": {map[string]string{"settings.gradle.kts": "include(\"a\")\nproject(\":a\").buildFileName = \"gradle/build.gradle.kts\"\napply(from = \"more.gradle.kts\")\n", "more.gradle.kts": "",
			"a/gradle/build.gradle.kts": "plugins { java }\ndependencies { implementation(\"g:a:1.0\") }\n"}, "a/gradle/build.gradle.kts", "g:a:1.0/"},
		"../b/build.gradle under an apply (l10)": {map[string]string{"settings.gradle": "include 'a', 'b'\nproject(':a').buildFileName = '../b/build.gradle'\napply from: 'more.gradle'\n", "more.gradle": "",
			"b/build.gradle": gradleDep("bbg")}, "b/build.gradle", "g:bbg:1.0/"},
	} {
		if _, _, rows := customRead(t, c.files, c.rel); rows != c.want {
			t.Errorf("%s: %s rows %q; Gradle and 0.29.316 read %q", name, c.rel, rows, c.want)
		}
	}
}

// Round 18 of the review (R18-1), against Gradle 9.9.3 (the reviewer's
// fixtures b01, b04): parity is parity for the whole tree. Untrusted
// settings set no status 0.29.316 did not set: a blanket unknownAll on the
// outer build reached buildSrc and every nested build through evalFor, so
// rows 0.29.316 read with versions were withheld.
func TestCustomBuildFileRoundEighteen(t *testing.T) {
	bs := "repositories { mavenCentral() }\ndependencies { implementation 'g:x:1.0' }\n"
	for name, files := range map[string]map[string]string{
		"a custom name and an apply (b01)": {"settings.gradle": "include 'a'\nproject(':a').buildFileName = 'a.gradle'\napply from: 'extra.gradle'\n", "extra.gradle": "",
			"a/a.gradle": gradleDep("a"), "buildSrc/build.gradle": bs},
		"a Kotlin default name and an apply (b04)": {"settings.gradle.kts": "include(\"a\")\nproject(\":a\").buildFileName = \"build.gradle.kts\"\napply(from = \"extra.gradle.kts\")\n", "extra.gradle.kts": "",
			"a/build.gradle.kts": "plugins { java }\n", "buildSrc/build.gradle": bs},
	} {
		if _, _, rows := customRead(t, files, "buildSrc/build.gradle"); rows != "g:x:1.0/" {
			t.Errorf("%s: buildSrc/build.gradle rows %q; Gradle and 0.29.316 read g:x:1.0", name, rows)
		}
	}
}

// Round 19 of the review (R19-1, R19-2), against Gradle 9.9.3 (the
// reviewer's fixtures w01, v04, u01): in untrusted settings the status
// marks are 0.29.316's own. The setters and the "BuildFileName" match it
// never marked no longer withhold buildSrc or a nested build (it read
// them); a root's or a loop's name it marked (and 0.29.317 reads) is marked
// when dropped, so a file it names inside a nested build is not read with
// that build's values.
func TestCustomBuildFileRoundNineteen(t *testing.T) {
	bs := "repositories { mavenCentral() }\ndependencies { implementation 'g:x:1.0' }\n"
	files := map[string]string{"settings.gradle": "include 'a', 'b'\nproject(':b').buildFileName = 'b.gradle'\nproject(':a').setBuildFileName('a.gradle')\n",
		"b/b.gradle": gradleDep("b"), "buildSrc/build.gradle": bs,
		"samples/demo/settings.gradle": "", "samples/demo/build.gradle": "plugins { id 'java' }\ndependencies { implementation 'g:y:1.0' }\n"}
	for rel, want := range map[string]string{"buildSrc/build.gradle": "g:x:1.0/", "samples/demo/build.gradle": "g:y:1.0/"} {
		if _, _, rows := customRead(t, files, rel); rows != want {
			t.Errorf("a setter in the settings (w01, v04): %s rows %q; Gradle and 0.29.316 read %q", rel, rows, want)
		}
	}
	for name, settings := range map[string]string{
		"setName":                             "include 'a'\nproject(':a').setName('zz')\n",
		"a loop whose body is a setter (v03)": "include 'a'\nrootProject.children.each { p -> p.setBuildFileName(\"${p.name}.gradle\") }\n",
	} {
		files := map[string]string{"settings.gradle": settings, "buildSrc/build.gradle": bs}
		if _, _, rows := customRead(t, files, "buildSrc/build.gradle"); rows != "g:x:1.0/" {
			t.Errorf("%s: buildSrc rows %q; Gradle and 0.29.316 read g:x:1.0", name, rows)
		}
	}
	// The loop, read, then a return (u04): 0.29.316 marked the loop, so a
	// nested build Gradle does not run from the root stays withheld.
	files = map[string]string{"settings.gradle": "include 'a'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\nif (false) { return }\n",
		"a/a.gradle": gradleDep("a"), "samples/demo/settings.gradle": "", "samples/demo/build.gradle": "plugins { id 'java' }\ndependencies { implementation 'g:y:1.0' }\n"}
	if _, _, rows := customRead(t, files, "samples/demo/build.gradle"); strings.Contains(rows, ":1.0/") {
		t.Errorf("a loop then a return (u04): samples/demo rows %q; 0.29.316 withheld them", rows)
	}
	files = map[string]string{"settings.gradle": "rootProject.buildFileName = 'sub/build.gradle'\napply from: 'more.gradle'\n", "more.gradle": "",
		"gradle.properties": "v=1.0\n", "sub/settings.gradle": "", "sub/gradle.properties": "v=2.0\n",
		"sub/build.gradle": "plugins { id 'java' }\ndependencies { implementation \"g:x:$v\" }\n"}
	if _, _, rows := customRead(t, files, "sub/build.gradle"); strings.Contains(rows, "g:x:2.0") {
		t.Errorf("a dropped root name inside a nested build (u01): rows %q; Gradle gives g:x:1.0, 0.29.316 withheld it", rows)
	}
}

// Round 21 of the review (R21-1): the children loop's name obeys the rule
// the other forms' names obey (s.value's gradleInterpolatedLimit; SR-17),
// and the names it builds are charged (children x name length): a 1 MB
// settings file made 2.4 GB of names (the template) or 13.5 s of joins and
// stats (the literal), uncharged.
func TestCustomBuildFileRoundTwentyOne(t *testing.T) {
	long := strings.Repeat("x", gradleInterpolatedLimit+1)
	files := map[string]string{"settings.gradle": "include 'a'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}" + long + ".gradle\" }\n",
		"a/build.gradle": gradleDep("abg")}
	if _, _, rows := customRead(t, files, "a/build.gradle"); rows != "g:abg:1.0/" {
		t.Errorf("a loop name over the cap: a/build.gradle rows %q; the loop is not read (0.29.316 read g:abg:1.0)", rows)
	}
	// The charge: the evaluation's work grows by at least children x the
	// added length between a 1,000-byte name and a 2,000-byte one (their
	// work is otherwise equal: 346,085 each before the charge).
	work := func(n int) int {
		var b strings.Builder
		for i := 0; i < 200; i++ {
			fmt.Fprintf(&b, "include 'p%d'\n", i)
		}
		b.WriteString("rootProject.children.each { it.buildFileName = '" + strings.Repeat("y", n) + ".gradle' }\n")
		root := writeTree(t, map[string]string{"settings.gradle": b.String(), "build.gradle": gradleDep("root")})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, "build.gradle")).work
	}
	if short, long := work(1000), work(2000); long-short < 200*1000 {
		t.Errorf("200 children x a 2,000-byte name charged %d more than a 1,000-byte name; want at least %d", long-short, 200*1000)
	}
}

// Round 22 of the review (R22-1): the children loop's entry charge counts
// the bytes of its tokens, not only their number. A loop run per element of
// a list, with a long parameter name, was scanned byte by byte
// (assignsProjectNames, gradleRenameAt) and its name strings rebuilt on
// every call, uncharged: a 7.9 MB settings file ran the child past its CPU
// limit where 0.29.316 took 0.65 s.
func TestCustomBuildFileRoundTwentyTwo(t *testing.T) {
	for name, body := range map[string]string{
		"a template body":  "%s -> %s.buildFileName = \"${%s.name}.gradle\"",
		"a read-only body": "%s -> println %s%.0s",
	} {
		work := func(l int) int {
			q := "q" + strings.Repeat("z", l)
			var elems []string
			for i := 0; i < 50; i++ {
				elems = append(elems, fmt.Sprintf("'e%d'", i))
			}
			settings := "include 'a'\n[" + strings.Join(elems, ",") + "].each { rootProject.children.each { " + fmt.Sprintf(body, q, q, q) + " } }\n"
			root := writeTree(t, map[string]string{"settings.gradle": settings, "build.gradle": gradleDep("root")})
			tr := newGradleTree(root, nil)
			defer tr.Close()
			return tr.evalFor(filepath.Join(root, "build.gradle")).work
		}
		if short, long := work(1000), work(2000); long-short < 50*1000 {
			t.Errorf("%s: 50 calls with a 2,000-byte parameter charged %d more than with a 1,000-byte one; want at least %d", name, long-short, 50*1000)
		}
	}
}

// Round 22 (R22-2's charge): each child's own name copied into the template
// is charged. Measured: 100 children whose names grow from 1,000 to 2,000
// bytes add 200,000 work without that charge (the rest of the build) and
// 300,000 with it (100 x 1,000 more); the pin sits between.
func TestCustomBuildFileRoundTwentyTwoChildNames(t *testing.T) {
	work := func(l int) int {
		var b strings.Builder
		for i := 0; i < 100; i++ {
			fmt.Fprintf(&b, "include '%s%d'\n", strings.Repeat("n", l), i)
		}
		b.WriteString("rootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n")
		root := writeTree(t, map[string]string{"settings.gradle": b.String(), "build.gradle": gradleDep("root")})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, "build.gradle")).work
	}
	if short, long := work(1000), work(2000); long-short < 250000 {
		t.Errorf("100 children with 2,000-byte names charged %d more than with 1,000-byte ones; want at least 250,000 (their names copied in)", long-short)
	}
}

// Round 23 of the review (R23-1, R23-2, X1): costs a hostile settings file
// could raise past the child's CPU limit, each local. s.value checks a
// token's length before scanning or copying it (a 1 MB literal in a list
// loop was scanned and copied on every run); status finds an unknown
// directory by the file's ancestors (it compared every unknown directory
// for every file 0.29.317 asks about); the settings' buildscript body scan
// is charged.
func TestCustomBuildFileRoundTwentyThree(t *testing.T) {
	// R23-1: 100,000 runs of a 4 MB root name (the reviewer measured 33 s of
	// CPU before the fix).
	elems := make([]string, 100000)
	for i := range elems {
		elems[i] = fmt.Sprintf("'%d'", i)
	}
	settings := "[" + strings.Join(elems, ",") + "].each { rootProject.buildFileName = '" + strings.Repeat("x", 4<<20) + "' }\n"
	root := writeTree(t, map[string]string{"settings.gradle": settings, "build.gradle": gradleDep("root")})
	start := time.Now()
	tr := newGradleTree(root, nil)
	tr.evalFor(filepath.Join(root, "build.gradle"))
	tr.Close()
	// Wall time only without the race detector (see TestCustomBuildFileRoundSeven).
	if d := time.Since(start); !raceEnabled && d > 5*time.Second {
		t.Errorf("100,000 runs of a 4 MB root name took %v", d)
	}
	// R23-2: 5,000 status questions against 100,000 unknown directories.
	var b strings.Builder
	b.WriteString("if (foo) {\n")
	for i := 0; i < 100000; i++ {
		fmt.Fprintf(&b, "include 'q%d'\n", i)
	}
	b.WriteString("}\n")
	root = writeTree(t, map[string]string{"settings.gradle": b.String(), "build.gradle": gradleDep("root")})
	tr = newGradleTree(root, nil)
	defer tr.Close()
	e := tr.evalFor(filepath.Join(root, "build.gradle"))
	start = time.Now()
	for i := 0; i < 5000; i++ {
		e.status(filepath.Join(root, fmt.Sprintf("d%d", i), "x.gradle"))
	}
	if d := time.Since(start); !raceEnabled && d > 3*time.Second {
		t.Errorf("5,000 status questions against 100,000 unknown directories took %v", d)
	}
	// X1: the buildscript body is scanned once per body (round 24, R24-3,
	// pinned in TestCustomBuildFileRoundTwentyFour); its cost is the index's
	// one pass (round 25, R25-2).
}

// Round 24 of the review (R24-1, R24-3), against Gradle 9.9.3 (the
// reviewer's fixtures n02, l04, BS_1000): s.value keeps 0.29.316's answers
// and charges a token's bytes instead of returning unknown past a length
// (round 23's early return answered unknown where 0.29.316 answered known:
// a long identifier holding a short value, a long plain literal); and the
// settings' buildscript body is scanned once per body, not once per run.
func TestCustomBuildFileRoundTwentyFour(t *testing.T) {
	long := "v" + strings.Repeat("x", gradleInterpolatedLimit+1)
	files := map[string]string{
		"settings.gradle": "def " + long + " = 'myname'\nrootProject.name = " + long + "\n",
		"build.gradle":    "plugins { id 'java' }\ndependencies { implementation \"g:${rootProject.name}:1.0\" }\n"}
	if _, _, rows := customRead(t, files, "build.gradle"); rows != "g:myname:1.0/" {
		t.Errorf("a long identifier holding the root's name (n02): rows %q; Gradle and 0.29.316 give g:myname:1.0", rows)
	}
	files = map[string]string{
		"settings.gradle":  "def " + long + " = 'sub'\ninclude 'a'\nproject(':a').projectDir = file(" + long + ")\n",
		"sub/build.gradle": gradleDep("x")}
	if _, _, rows := customRead(t, files, "sub/build.gradle"); rows != "g:x:1.0/" {
		t.Errorf("a long identifier holding a directory (l04): rows %q; Gradle and 0.29.316 give g:x:1.0", rows)
	}
	// R24-3: a list loop around a large buildscript body reads, as 0.29.316 did.
	elems := make([]string, 1000)
	for i := range elems {
		elems[i] = fmt.Sprintf("'%d'", i)
	}
	settings := "[" + strings.Join(elems, ",") + "].each { buildscript { " + strings.Repeat("'a' ", 500000) + "} }\n"
	root := writeTree(t, map[string]string{"settings.gradle": settings, "build.gradle": gradleDep("root")})
	if d := NewWalk(root, nil).Read(filepath.Join(root, "build.gradle"), Options{}); d.Failure != nil || len(d.Deps) != 1 {
		t.Errorf("1,000 runs of a 500,000-token buildscript body: failure %v, %d rows; 0.29.316 read it", d.Failure, len(d.Deps))
	}
}

// Round 26 of the review (R26-1, plugins subject): the settings'
// pluginManagement body is charged by what it scans on every run: each
// statement's length (gradleBySettings reads the whole local), and the
// reset of every pmPlugins entry. Uncharged, a list loop around it ran the
// child past its CPU limit where 0.29.316 took 0.2 s.
func TestCustomBuildFileRoundTwentySix(t *testing.T) {
	elems := make([]string, 50)
	for i := range elems {
		elems[i] = fmt.Sprintf("'%d'", i)
	}
	work := func(settings string) int {
		root := writeTree(t, map[string]string{"settings.gradle": settings, "build.gradle": gradleDep("root")})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, "build.gradle")).work
	}
	local := func(l int) string {
		return "[" + strings.Join(elems, ",") + "].each { pluginManagement { def x = 1" + strings.Repeat(" + 1", l) + " } }\n"
	}
	if short, long := work(local(1000)), work(local(2000)); long-short < 50*1000 {
		t.Errorf("50 runs of a pluginManagement local 1,000 tokens longer charged %d more; want at least %d", long-short, 50*1000)
	}
	reset := func(ids int) string {
		var b strings.Builder
		b.WriteString("pluginManagement { plugins {\n")
		for i := 0; i < ids; i++ {
			fmt.Fprintf(&b, "id 'p%d' version '1'\n", i)
		}
		b.WriteString("} }\n[" + strings.Join(elems, ",") + "].each { pluginManagement { def y = 1 } }\n")
		return b.String()
	}
	if short, long := work(reset(1000)), work(reset(2000)); long-short < 50*1000 {
		t.Errorf("50 resets of 1,000 more pluginManagement ids charged %d more; want at least %d", long-short, 50*1000)
	}
}

// Round 27 of the review (R27-1, R27-2, R27-3): every settings arm that
// reads a statement's bytes on each run charges them (one helper,
// chargeStmt; and the settings plugins{} id store). Charged by token
// count, a 4 MB plugin id in a list loop cost 21 s and the child's pass.
func TestCustomBuildFileRoundTwentySeven(t *testing.T) {
	elems := make([]string, 50)
	for i := range elems {
		elems[i] = fmt.Sprintf("'%d'", i)
	}
	loop := "[" + strings.Join(elems, ",") + "].each { "
	work := func(settings string) int {
		root := writeTree(t, map[string]string{"settings.gradle": settings, "build.gradle": gradleDep("root")})
		tr := newGradleTree(root, nil)
		defer tr.Close()
		return tr.evalFor(filepath.Join(root, "build.gradle")).work
	}
	for name, shape := range map[string]func(string) string{
		"a pluginManagement plugin id (R27-1)": func(id string) string {
			return loop + "pluginManagement { plugins { id '" + id + "' version '1' } } }\n"
		},
		"a settings plugins id (R27-2)": func(id string) string { return loop + "plugins { id '" + id + "' } }\n" },
		"a project path (R27-3)":        func(id string) string { return loop + "project('" + id + "').setName('x') }\n" },
	} {
		short, long := work(shape(strings.Repeat("p", 1000))), work(shape(strings.Repeat("p", 2000)))
		if long-short < 50*1000 {
			t.Errorf("%s: 50 runs with 1,000 more bytes charged %d more; want at least %d", name, long-short, 50*1000)
		}
	}
}
