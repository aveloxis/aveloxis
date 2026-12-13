// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"maps"
	"strings"
	"testing"
	"time"
)

// wb6wTree is round 6's W fixture (WB/r6-W/fx/w.json): an included build
// gradle/plugins whose subproject conv has the script plugin my-conv, the
// root applying my-conv 1.0 and a applying pluginManagement's x 1.0. The
// settings' includeBuild argument is arg.
func wb6wTree(arg string, kts bool) map[string]string {
	f := map[string]string{
		"gradle/plugins/settings.gradle":                     "rootProject.name = 'plugins'\ninclude 'conv'\n",
		"gradle/plugins/build.gradle":                        "\n",
		"gradle/plugins/conv/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"gradle/plugins/conv/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
	}
	if kts {
		f["settings.gradle.kts"] = "pluginManagement { includeBuild(" + arg + ")\n repositories { maven { url = uri(\"file:///fx/m2\") } }\n plugins { id(\"com.example.x\") version \"1.0\" } }\ninclude(\"a\")\n"
		f["build.gradle.kts"] = "plugins { id(\"my-conv\") version \"1.0\" }\n"
		f["a/build.gradle.kts"] = "plugins { id(\"com.example.x\") }\n"
		return f
	}
	f["settings.gradle"] = "pluginManagement { includeBuild(" + arg + ")\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n"
	f["build.gradle"] = "plugins { id 'my-conv' version '1.0' }\n"
	f["a/build.gradle"] = "plugins { id 'com.example.x' }\n"
	return f
}

// Round 6 of the whole-branch review of 0.29.315 to 0.29.324, W-1: the
// includeBuild resolver cleaned the literal before following .parentFile,
// but java.io.File keeps "." and ".." and getParentFile strips only the
// last segment. new File(rootDir, 'gradle/plugins/.').parentFile (w01),
// 'gradle/plugins/conv/..' (w02), Kotlin File(rootDir, "gradle/plugins/.")
// (w03), rootDir.resolve("gradle/plugins/.") (w04) and
// .absoluteFile.parentFile (w05) include gradle/plugins (Gradle 9.9.3,
// WB/r6-W/out/oracle-w.txt: no root row, a's x 1.0); 0.29.324 read gradle/
// and stored a phantom my-conv 1.0 at the root. In w09 the wrong directory
// (tools/) held a script of the root's published com.example.y, and its
// row was dropped where Gradle declares com.example.y 1.0. A "." or ".."
// segment in a Java File form's literal followed by .parentFile is now an
// include the reader does not read (the root's row withheld, never a wrong
// value, never dropped). file('..').parentFile (w06) is read: Gradle's
// file() normalises first, and Gradle includes gradle/plugins as w00 does.
func TestWB6W1AJavaFileDotSegmentBeforeParentFileIsNotRead(t *testing.T) {
	const conv = "my-conv:my-conv.gradle.plugin"
	const x = "com.example.x:com.example.x.gradle.plugin"
	const y = "com.example.y:com.example.y.gradle.plugin"
	controlA := x + ":/value_not_read build"
	unread := conv + ":/value_not_read build"
	for _, c := range []struct {
		name, arg string
		kts       bool
		root, a   string
	}{
		{"w00_control", "'gradle/plugins'", false, "", controlA},
		{"w01_newfile_dot_parent", "new File(rootDir, 'gradle/plugins/.').parentFile", false, unread, ""},
		{"w02_newfile_dotdot_parent", "new File(rootDir, 'gradle/plugins/conv/..').parentFile", false, unread, ""},
		{"w03_kts_File_dot_parent", "File(rootDir, \"gradle/plugins/.\").parentFile", true, unread, ""},
		{"w04_kts_resolve_dot_parent", "rootDir.resolve(\"gradle/plugins/.\").parentFile", true, unread, ""},
		{"w05_newfile_dotdot_absfile_parent", "new File(rootDir, 'gradle/plugins/conv/..').absoluteFile.parentFile", false, unread, ""},
		{"w06_file_dotdot_parent", "file('gradle/plugins/conv/x/..').parentFile", false, "", controlA},
		// What must still work: a Java File form with no dot segment, and
		// one with a dot segment but no parentFile (Gradle includes the
		// directory the literal names, as s15 and s12 do).
		{"newfile_parent", "new File(rootDir, 'gradle/plugins/conv').parentFile", false, "", controlA},
		{"newfile_dot_no_parent", "new File(rootDir, 'gradle/./plugins')", false, "", controlA},
	} {
		f := wb6wTree(c.arg, c.kts)
		root, a := "build.gradle", "a/build.gradle"
		if c.kts {
			root, a = "build.gradle.kts", "a/build.gradle.kts"
		}
		if got := pluginRows(t, f, root); got != c.root {
			t.Errorf("%s %s: %q; want %q", c.name, root, got, c.root)
		}
		if got := pluginRows(t, f, a); got != c.a {
			t.Errorf("%s %s: %q; want %q", c.name, a, got, c.a)
		}
	}
	// w09: tools/plugins/. names tools/plugins, whose conv2 has my-conv; the
	// parent the cleaned literal gave, tools/, holds a script of the root's
	// published com.example.y (Gradle declares com.example.y 1.0 at the
	// root and a's x 1.0). Withheld, not dropped.
	w09 := map[string]string{
		"settings.gradle":                                    "pluginManagement { includeBuild(new File(rootDir, 'tools/plugins/.').parentFile)\n repositories { maven { url 'file:///fx/m2' } }\n plugins { id 'com.example.x' version '1.0' } }\ninclude 'a'\n",
		"build.gradle":                                       "plugins { id 'com.example.y' version '1.0' }\n",
		"a/build.gradle":                                     "plugins { id 'com.example.x' }\n",
		"tools/plugins/settings.gradle":                      "rootProject.name = 'plugins'\ninclude 'conv2'\n",
		"tools/plugins/build.gradle":                         "\n",
		"tools/plugins/conv2/build.gradle":                   "plugins { id 'groovy-gradle-plugin' }\n",
		"tools/plugins/conv2/src/main/groovy/my-conv.gradle": "plugins { id 'base' }\n",
		"tools/other/src/main/groovy/com.example.y.gradle":   "plugins { id 'base' }\n",
	}
	if got, want := pluginRows(t, w09, "build.gradle"), y+":/value_not_read build"; got != want {
		t.Errorf("w09 build.gradle: %q; want %q", got, want)
	}
}

// gradleIncludedBuildDir is the resolver's answer without its steps (the
// resolver's tests read it).
func gradleIncludedBuildDir(args []gradleTok) (string, bool) {
	rel, ok, _ := gradleIncludedBuildDirSteps(args)
	return rel, ok
}

// The resolver's edges for W-1: the Java File forms keep "." and "..",
// file(..) normalises.
func TestWB6W1IncludedBuildDirDotEdges(t *testing.T) {
	toks := func(src string) []gradleTok {
		ts := gradleTokens(src, gradleGroovy)
		if len(ts) > 0 && ts[0].kind == 'p' && ts[0].text == "(" {
			ts = ts[1:]
		}
		return ts
	}
	for _, c := range []struct {
		src  string
		want string // "" is not known
	}{
		{"(new File(rootDir, 'gradle/plugins/.').parentFile)", ""},
		// The "." is kept by .parentFile, which strips plugins: gradle
		// (round 7, Z-6; Gradle 9.9.3, WB/fix16/fx/oracle-f16c.txt x16).
		{"(new File(rootDir, 'gradle/./plugins').parentFile)", "gradle"},
		{"(new File(settingsDir, 'gradle/plugins/conv/..').canonicalFile.parentFile)", ""},
		{"(File(rootDir, \"gradle/plugins/.\").parentFile)", ""},
		{"(rootDir.resolve(\"gradle/plugins/.\").parentFile)", ""},
		{"(settingsDir.resolve(\"gradle/plugins/..\").absoluteFile.parentFile)", ""},
		{"(new File(rootDir, 'gradle/plugins/.'))", "gradle/plugins"},
		{"(new File(rootDir, 'gradle/plugins/conv').parentFile)", "gradle/plugins"},
		{"(new File(rootDir, 'gradle/plugins/conv/').parentFile)", "gradle/plugins"},
		{"(file('gradle/plugins/conv/x/..').parentFile)", "gradle/plugins"},
		{"(file('./gradle/plugins/conv').parentFile)", "gradle/plugins"},
		{"(file('gradle/plugins/conv').parentFile.path)", "gradle/plugins"},
	} {
		got, ok := gradleIncludedBuildDir(toks(c.src))
		if !ok {
			got = ""
		}
		if got != c.want {
			t.Errorf("includeBuild %s: %q (%v); want %q", c.src, got, ok, c.want)
		}
	}
}

// Round 6, X-1: each .parentFile ran filepath.Dir over the whole remaining
// path, O(length x accessors), and the accessors of one dotted token were
// charged as one token: includeBuild(file('a/a/../z').parentFile x 200,000)
// (2.6 MB) took 40.5 s where 0.29.323 took 0.06 s, and at the 8 MiB cap
// about 415 s, past the manifest child's CPU limit (WB/r6-X/gen.py parent,
// parent_sep). The parent is taken by slicing now, and each accessor is
// charged.
func TestWB6X1IncludeBuildAccessorsAreLinearAndCharged(t *testing.T) {
	// The resolver alone: 200,000 accessors over a path of 200,002 segments,
	// as one dotted token and as separate ones.
	const p = 200000
	lit := "'" + strings.Repeat("a/", p+2) + "z'"
	for name, src := range map[string]string{
		"one token":  "(file(" + lit + ")" + strings.Repeat(".parentFile", p) + ")",
		"separately": "(file(" + lit + ")" + strings.Repeat(" .parentFile", p) + ")",
	} {
		ts := gradleTokens(src, gradleGroovy)[1:]
		start := time.Now()
		got, ok, steps := gradleIncludedBuildDirSteps(ts)
		// Wall time only without the race detector, whose slowdown is not
		// uniform (race_on_test.go); the steps below are counted under it
		// too. CI's non-race manifest step and the weekly manifest-speed job
		// judge the time (perPushTests, fullFormTests; 0.29.332, the
		// whole-branch review's round 16).
		if d := time.Since(start); !raceEnabled && d > 5*time.Second {
			t.Errorf("%s: 200,000 parentFile accessors took %v", name, d)
		}
		if !ok || got != "a/a/a" {
			t.Errorf("%s: %q (%v); want a/a/a", name, got, ok)
		}
		if steps < p {
			t.Errorf("%s: %d steps for %d accessors; each accessor is counted", name, steps, p)
		}
	}
	// The charge reaches the evaluation's work counter: two builds of equal
	// baseline (the same literal, the same bytes), one through includeBuild
	// and one through a call of the same length that is not one, differing
	// only in the number of accessors (.absoluteFile, so both name the same
	// directory). The includeBuild's extra accessors are charged; the
	// other's are not followed at all.
	const many, few = 4000, 2000
	long := "'" + strings.Repeat("a/", many+2) + "z'"
	build := func(callee string, n int) int {
		files := map[string]string{
			"settings.gradle": callee + "(file(" + long + ")" + strings.Repeat(".absoluteFile", n) + ")\ninclude 'a'\n",
			"build.gradle":    "",
			"a/build.gradle":  "dependencies { implementation 'g:a:1.0' }\n",
		}
		root := gradleWriteFiles(t, maps.Clone(files))
		d, _, work := gradleWork(t, root, "a/build.gradle")
		if d.Failure != nil {
			t.Fatalf("%s x %d: %v", callee, n, d.Failure)
		}
		return work
	}
	inc := build("includeBuild", many) - build("includeBuild", few)
	other := build("includeBuilx", many) - build("includeBuilx", few)
	if inc-other < many-few {
		t.Errorf("%d more accessors charged %d over the baseline's %d; each accessor is charged", many-few, inc-other, other)
	}
}

// Round 6, X-2 and V-6: after a decided project(':a').buildFileName, a later
// file-name mention that cannot name project a dropped a's claim (round 5,
// R-8, read every later mention as able to override every project), so an
// earlier collection's a/a.gradle rows were deleted where Gradle 9.9.3 reads
// a/a.gradle: a later rootProject.buildFileName (r1; the same settings with
// the root name first, r3, kept the claim: WB/r6-X/oq3, both orders read
// a/a.gradle and r.gradle), another project's undecided name (L03) and a
// string that only names the property (println 'buildFileName', L04)
// (Gradle 9.9.3, WB/r6-V/or-v2.txt, or-v3.txt L01, L03). A root name now
// overrides only the root project's name, and a non-root project's claim is
// dropped only by a later mention that can name that project: one whose
// statement's target is not a decided project(..) of another (a loop, a
// computed or undecided target), or a literal-keyed write of the name.
// head323's answer (a/a.gradle claimed as failed) is back. What must still
// work (R-8): a later children loop (r8_decided_then_loop), a later
// undecided name for the same project and a later computed target drop the
// claim.
func TestWB6X2ALaterMentionThatCannotNameTheProjectKeepsItsClaim(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "r1_root_after", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':a').buildFileName = 'a.gradle'\nrootProject.buildFileName = 'r.gradle'\ndef count = 0\ncount += 1\n",
			projects: []string{"a/a.gradle", "a/build.gradle", "r.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "r.gradle": "-"}},
		{name: "r3_root_before", settingsFile: "settings.gradle", settings: "include 'a'\nrootProject.buildFileName = 'r.gradle'\nproject(':a').buildFileName = 'a.gradle'\ndef count = 0\ncount += 1\n",
			projects: []string{"a/a.gradle", "a/build.gradle", "r.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "r.gradle": "-"}},
		{name: "L01_root_override_other_project_apply", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\nrootProject.buildFileName = 'r.gradle'\napply from: 'x.gradle'\n",
			projects: []string{"a/a.gradle", "r.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "r.gradle": "-"}},
		{name: "L03_other_project_undecided_after", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a', 'b'\nproject(':a').buildFileName = 'a.gradle'\nproject(':b').buildFileName = System.getenv('NOPE') ?: 'b.gradle'\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "b/b.gradle": "-"}},
		{name: "L04_string_mention_after", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\nprintln 'buildFileName'\napply from: 'x.gradle'\n",
			projects: []string{"a/a.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL"}},
		{name: "x2_other_project_setter_after", settingsFile: "settings.gradle", settings: "include 'a', 'b'\nproject(':a').buildFileName = 'a.gradle'\nproject(':b').setBuildFileName('b.gradle')\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "b/b.gradle": "-"}},
		// What must still work: these can name project a.
		{name: "x2_same_project_undecided_after", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':a').buildFileName = 'a.gradle'\nproject(':a').buildFileName = System.getenv('NOPE') ?: 'z.gradle'\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/z.gradle": "-"}},
		{name: "x2_computed_target_after", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':a').buildFileName = 'a.gradle'\ndef p = ':a'\nproject(p).buildFileName = 'z.gradle'\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/z.gradle": "-"}},
		{name: "x2_find_project_after", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':a').buildFileName = 'a.gradle'\nfindProject(':a')?.buildFileName = 'z.gradle'\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/z.gradle": "-"}},
		{name: "x2_literal_key_after", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':a').buildFileName = 'a.gradle'\nproject(':a')['buildFileName'] = 'z.gradle'\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/z.gradle": "-"}},
		{name: "r8_decided_then_loop", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':a').buildFileName = 'a.gradle'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}-x.gradle\" }\n",
			projects: []string{"a/a-x.gradle", "a/a.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/a-x.gradle": "-"}},
		{name: "x2_root_decided_then_root_name", settingsFile: "settings.gradle", settings: "include 'a'\nproject(':').buildFileName = 'main.gradle'\nrootProject.buildFileName = 'other.gradle'\ndef key = 'q'\next.set(key, 'x')\n",
			projects: []string{"a/build.gradle", "main.gradle", "other.gradle"},
			want:     map[string]string{"main.gradle": "-", "other.gradle": "-"}},
	})
}

// X-2 in the corpus: Tencent-TDS/KuiklyUI's settings (WB/r3-J/ext) name
// eight projects' build.2.1.21.gradle.kts through a val named buildFileName
// and end with rootProject.buildFileName = buildFileName; 0.29.324 dropped
// all eight claims (WB/r6-X/kuikly). head323's answer: each claimed as
// failed.
func TestWB6X2KuiklyUIKeepsItsEightClaims(t *testing.T) {
	settings := "pluginManagement {\n    repositories {\n        google()\n        gradlePluginPortal()\n        mavenCentral()\n    }\n}\n\n" +
		"val buildFileName = \"build.2.1.21.gradle.kts\"\n\ninclude(\":androidApp\")\ninclude(\":demo\")\n\n"
	named := []string{"core-annotations", "core-ksp", "core", "core-wx", "core-render-android", "h5App", "miniApp", "compose"}
	for _, p := range named[:5] {
		settings += "include(\":" + p + "\")\nproject(\":" + p + "\").buildFileName = buildFileName\n\n"
	}
	settings += "include(\":core-render-web:base\")\ninclude(\":core-render-web:h5\")\ninclude(\":core-render-web:miniapp\")\n\n"
	for _, p := range named[5:] {
		settings += "include(\":" + p + "\")\nproject(\":" + p + "\").buildFileName = buildFileName\n"
	}
	settings += "\nrootProject.buildFileName = buildFileName\n"
	c := wb2hCase{name: "kuikly", settingsFile: "settings.gradle.kts", settings: settings, want: map[string]string{}}
	for _, p := range named {
		f := p + "/build.2.1.21.gradle.kts"
		c.projects = append(c.projects, f)
		c.want[f] = "FAIL"
	}
	wb2hCheck(t, []wb2hCase{c})
}

// Fixer 15's shapes around X-2 (WB/fix15/or/f15.json, f15b.json; Gradle
// 9.9.3, WB/fix15/or/oracle-f15.txt, oracle-f15b.txt): a project's decided
// name and a later undecided directory of its parent (f02: Gradle reads
// a/b/b.gradle, the child keeps its directory), a later name of another
// project in a hook the walk does not run (f05: a/a.gradle) and a later read
// of the name (f06: a/a.gradle) keep the claim; a later name of the same
// project in a hook drops it (f09: Gradle reads a/z.gradle).
func TestWB6X2FixerShapes(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "f02_parent_dir_moves_child", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a', 'a:b'\nproject(':a:b').buildFileName = 'b.gradle'\nproject(':a').projectDir = file(System.getenv('NOPE') ?: 'x')\n",
			projects: []string{"a/b/b.gradle", "x/b/b.gradle"},
			want:     map[string]string{"a/b/b.gradle": "FAIL"}},
		{name: "f05_root_name_then_other_hook", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a', 'b'\nproject(':a').buildFileName = 'a.gradle'\nrootProject.buildFileName = 'r.gradle'\ngradle.settingsEvaluated { project(':b').buildFileName = 'b.gradle' }\n",
			projects: []string{"a/a.gradle", "b/b.gradle", "r.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "b/b.gradle": "-", "r.gradle": "-"}},
		{name: "f06_read_after", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\nprintln project(':a').buildFileName\napply from: 'x.gradle'\n",
			projects: []string{"a/a.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL"}},
		{name: "f09_hook_same_project_after", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a'\nproject(':a').buildFileName = 'a.gradle'\ngradle.settingsEvaluated { project(':a').buildFileName = 'z.gradle' }\n",
			projects: []string{"a/a.gradle", "a/z.gradle"},
			want:     map[string]string{"a/a.gradle": "-", "a/z.gradle": "-"}},
	})
}

// The subscript form names its project too (WB/fix15/or/f15d.json h02;
// Gradle 9.9.3 reads a/a.gradle and b/b.gradle, oracle-f15d.txt): a later
// project(':b')['buildFileName'] keeps a's claim.
func TestWB6X2SubscriptTarget(t *testing.T) {
	wb2hCheck(t, []wb2hCase{
		{name: "h02_other_project_subscript_after", settingsFile: "settings.gradle", settings: "rootProject.name='p'\ninclude 'a', 'b'\nproject(':a').buildFileName = 'a.gradle'\nproject(':b')['buildFileName'] = 'b.gradle'\n",
			projects: []string{"a/a.gradle", "b/b.gradle"},
			want:     map[string]string{"a/a.gradle": "FAIL", "b/b.gradle": "-"}},
	})
}
