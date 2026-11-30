// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.29.277: whose property a name is in a Gradle build (gradleBuild.lookup,
// gradleTree.at). The rules are the ones the build-tool harness saw Gradle
// 9.9.1 follow (build_tools_gradle_test.go); these tests pin the reader to
// them with no tool, in every run of the package.

// valueNotRead is the reader's answer for a version written with a name the
// build assigns twice.
const valueNotRead = answerWithheldPrefix + model.VersionReasonValueNotRead

// The reader's answers for the trees the harness runs Gradle over, each as
// Gradle gave it there (or, where the reader withholds, as the known
// differences record): one answer for each subject of the case, in order.
func TestTheReaderAnswersForProjectPropertiesAsGradleDid(t *testing.T) {
	want := map[string][]string{
		// The three the reader had wrong.
		"subprojects assigns; the root keeps the value of gradle.properties": {"2.0", "1.0"},
		"ext in the root and gradle.properties set one name":                 {"1.0", "2.0"},
		"subprojects assigns over a subproject's gradle.properties":          {"2.0"},
		// Their neighbours, which it had right and still has.
		"ext in the root, used by a subproject":                            {"2.0"},
		"ext in the root, named through rootProject":                       {"2.0"},
		"a script assigns inside allprojects":                              {"2.0", "2.0"},
		"allprojects assigns over gradle.properties":                       {"2.0", "2.0"},
		"a subproject's own gradle.properties":                             {"3.0", "1.0"},
		"a subproject's ext over the root's":                               {"3.0"},
		"a subproject's gradle.properties and the root's ext set one name": {"3.0"},
		"a project between the root and the subproject sets ext":           {"2.5"},
		"the root declares a subproject's dependencies with its own ext":   {"2.0"},
		"a script applied by the root sets ext":                            {"2.0"},
		// What the harness was asked to settle the rule.
		"a project between has gradle.properties: the one below inherits it over the root's ext":          {"3.0"},
		"the root's gradle.properties over the ext of a project between":                                  {"1.0", "2.5"},
		"the root's gradle.properties over the gradle.properties of a project between":                    {"1.0", "3.0"},
		"allprojects assigns over a subproject's gradle.properties":                                       {"2.0"},
		"subprojects of the root and of a project between: the nearer assigns last":                       {"2.5", "2.0"},
		"subprojects of the root assigns on the one below; the ext of the project between is not its own": {"2.0", "2.5"},
		"subprojects assigns; the subproject's own ext is assigned after":                                 {"3.0"},
		"subprojects assigns over the gradle.properties of a project between":                             {"2.0", "2.0"},
		"a script the root applies sets ext; gradle.properties sets the name too":                         {"1.0", "2.0"},
		"the root's gradle.properties; the subproject's own ext":                                          {"3.0"},
		"a subprojects block declares with a name the root's ext and gradle.properties both set":          {"1.0", "1.0"},
		"a subprojects block assigns and declares":                                                        {"2.0", "1.0", "2.0"},
		"rootProject names the root's own property, whatever the subproject has":                          {"2.0", "1.0", "2.0"},
		"rootProject named inside the root's own subprojects block":                                       {"1.0", "2.0"},
		// A name assigned twice has no version, and says why.
		"a value assigned twice before its use":                    {valueNotRead},
		"a value assigned twice in the root, read by a subproject": {valueNotRead},
		"allprojects assigns, then the root's own ext":             {"2.0", valueNotRead},
	}
	seen := map[string]bool{}
	for _, c := range gradleToolCases() {
		answers, pinned := want[c.name]
		if !pinned {
			continue
		}
		seen[c.name] = true
		if len(answers) != len(c.subjects) {
			t.Errorf("%s: %d answers pinned for %d subjects", c.name, len(answers), len(c.subjects))
			continue
		}
		root := writeToolTree(t, c.files, nil)
		for i, s := range c.subjects {
			if got := readerAnswer(t, root, s); got != answers[i] {
				t.Errorf("%s: %s %s is %q, want %q", c.name, s.manifest, s.dep, got, answers[i])
			}
		}
	}
	for name := range want {
		if !seen[name] {
			t.Errorf("no case of the harness is named %q: this test pins nothing for it", name)
		}
	}
}

// What a build file leaves is left ON a project: its own, or the ones
// below it.
func TestABuildFilesAssignmentsAreKeptByTheProjectTheyAreMadeOn(t *testing.T) {
	b := readGradleBuild("ext.own = '1'\n"+
		"subprojects {\n  ext.below = '2'\n  ext.both = '3'\n}\n"+
		"allprojects {\n  ext.all = '4'\n}\n"+
		"ext.both = '5'\n"+
		"ext.twice = '6'\next.twice = '7'\n"+
		"subprojects {\n  ext.twiceBelow = '8'\n}\nsubprojects {\n  ext.twiceBelow = '9'\n}\n", nil)
	self, selfGone, below, belowGone := b.resultByProject()
	if got, want := oracleJSON(self), `{"all":"4","both":"5","own":"1"}`; got != want {
		t.Errorf("the file's own project: %s, want %s", got, want)
	}
	if got, want := oracleJSON(below), `{"all":"4","below":"2","both":"3"}`; got != want {
		t.Errorf("the projects below: %s, want %s", got, want)
	}
	if !selfGone["twice"] || selfGone["twiceBelow"] || len(selfGone) != 1 {
		t.Errorf("names the file's own project has lost: %v, want twice alone", selfGone)
	}
	if !belowGone["twiceBelow"] || belowGone["twice"] || len(belowGone) != 1 {
		t.Errorf("names the projects below have lost: %v, want twiceBelow alone", belowGone)
	}
	// As one scope (a script that is not a project's build file): a name
	// with one value for its own project and another for those below is
	// not known.
	own, gone := b.result()
	if got, want := oracleJSON(own), `{"all":"4","below":"2","own":"1"}`; got != want {
		t.Errorf("as one scope: %s, want %s", got, want)
	}
	for _, name := range []string{"both", "twice", "twiceBelow"} {
		if !gone[name] {
			t.Errorf("as one scope, %s is not marked lost: %v", name, gone)
		}
	}
	// A file with no such block leaves what it did before.
	plain := readGradleBuild("ext.a = '1'\next.b = '2'\next.b = '3'\n", nil)
	self, selfGone, below, belowGone = plain.resultByProject()
	if oracleJSON(self) != `{"a":"1"}` || !selfGone["b"] || below != nil || belowGone != nil {
		t.Errorf("a file with no allprojects or subprojects block leaves %v, %v, %v, %v", self, selfGone, below, belowGone)
	}
}

// The three scopes a chain is asked in.
func TestAChainIsAskedInAScope(t *testing.T) {
	root := (*gradleVars)(nil).push(map[string]string{"x": "root", "onlyRoot": "r"}, map[string]bool{"lostInRoot": true})
	inherited := (*gradleVars)(nil).push(map[string]string{"x": "inherited", "y": "inherited", "z": "inherited"}, nil)
	rootProps := &gradleVars{own: map[string]string{"x": "props", "y": "props"}, parent: inherited, every: true, rootScope: root}
	own := rootProps.push(map[string]string{"x": "own"}, nil)
	onto := (*gradleVars)(nil).push(map[string]string{"y": "onto"}, map[string]bool{"lostOnto": true})
	chain := own.pushSeg(onto)
	chain.every = true
	for _, c := range []struct {
		name, value string
		ok, settled bool
	}{
		{"x", "own", true, true},
		{"y", "onto", true, true},
		{"z", "inherited", true, true},
		{"lostOnto", "", false, true},
		{"nobody", "", false, false},
		{gradleEveryScope + "x", "props", true, true}, // not the project's own file's, not the inherited one
		{gradleEveryScope + "y", "onto", true, true},
		{gradleEveryScope + "z", "", false, false},
		{gradleEveryScope + "lostOnto", "", false, true},
		{gradleRootScope + "x", "root", true, true},
		{gradleRootScope + "onlyRoot", "r", true, true},
		{gradleRootScope + "y", "", false, false},
		{gradleRootScope + "lostInRoot", "", false, true},
	} {
		v, ok, settled, _ := chain.find(c.name)
		if v != c.value || ok != c.ok || settled != c.settled {
			t.Errorf("%q: %q, found %v, settled %v; want %q, %v, %v", strings.ReplaceAll(c.name, "\x00", "\\0"), v, ok, settled, c.value, c.ok, c.settled)
		}
	}
	// A chain that knows no root settles nothing in the root's scope: the
	// name is then the project's own.
	if _, ok, settled, _ := inherited.find(gradleRootScope + "x"); ok || settled {
		t.Error("a chain with no root answered in the root's scope")
	}
}

// A script applied by many projects is read once for all whose scope answers
// alike, and the scopes a name is asked in are part of what must answer
// alike: a script that names rootProject.x, applied in two builds of the
// clone whose roots differ, is not read once for both.
func TestAnAppliedScriptIsNotReusedAcrossScopesThatAnswerOtherwise(t *testing.T) {
	script := "ext.fromRoot = rootProject.ext.v\n"
	// ONE script, applied by its path from each project.
	uses := func(up string) string {
		return "apply from: '" + up + "versions.gradle'\ndependencies {\n  implementation \"g:m:$fromRoot\"\n}\n"
	}
	files := map[string]string{
		"settings.gradle": "rootProject.name = 'outer'\n",
		"build.gradle":    "ext.v = '1.0'\n",
		// Each directory of the outer build has v=9.9 of its own, so the
		// plain name answers alike everywhere; only the root's differs.
		"gradle.properties":     "v=9.9\n",
		"versions.gradle":       script,
		"a/build.gradle":        uses("../"),
		"b/build.gradle":        uses("../"),
		"inner/settings.gradle": "rootProject.name = 'inner'\n",
		"inner/build.gradle":    "ext.v = '2.0'\n",
		"inner/c/build.gradle":  uses("../../"),
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	version := func(rel string) string {
		for _, d := range w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{}).Deps {
			if d.Name == "g:m" {
				return d.Version
			}
		}
		return "(no row)"
	}
	for rel, want := range map[string]string{"a/build.gradle": "1.0", "b/build.gradle": "1.0", "inner/c/build.gradle": "2.0"} {
		if got := version(rel); got != want {
			t.Errorf("%s: g:m at %q, want %q (the root's own v, not the 9.9 every project has)", rel, got, want)
		}
	}
}

// A version written with a name the build assigns twice has no version and
// says so, in each way a version is written.
func TestAVersionWrittenWithANameAssignedTwiceSaysSo(t *testing.T) {
	const twice = "ext.v = '1.0'\next.v = '2.0'\next.once = '3.0'\n"
	deps := "dependencies {\n" +
		"  implementation \"g:string:$v\"\n" +
		"  implementation \"g:braces:${v}\"\n" +
		"  implementation group: 'g', name: 'map', version: v\n" +
		"  implementation 'g:concat:' + v\n" +
		"  implementation \"g:once:$once\"\n" +
		"  implementation \"g:unknown:$nobody\"\n" +
		"  implementation 'g:none'\n}\n"
	check := func(where string, got map[string]model.LibyearDep) {
		t.Helper()
		for _, name := range []string{"g:string", "g:braces", "g:map", "g:concat"} {
			if d := got[name]; d.Version != "" || d.VersionReason != model.VersionReasonValueNotRead {
				t.Errorf("%s: %s at %q (%q), want no version and value_not_read", where, name, d.Version, d.VersionReason)
			}
		}
		if d := got["g:once"]; d.Version != "3.0" || d.VersionReason != "" {
			t.Errorf("%s: g:once at %q (%q), want 3.0", where, d.Version, d.VersionReason)
		}
		// A name nothing assigns, and a dependency with no version, are not
		// "assigned twice": no reason is made up for them.
		for _, name := range []string{"g:unknown", "g:none"} {
			if d := got[name]; d.Version != "" || d.VersionReason != "" {
				t.Errorf("%s: %s at %q (%q), want no version and no reason", where, name, d.Version, d.VersionReason)
			}
		}
	}
	read := func(files map[string]string, rel string) map[string]model.LibyearDep {
		root := writeTree(t, files)
		out := map[string]model.LibyearDep{}
		for _, d := range NewWalk(root, nil).Read(filepath.Join(root, filepath.FromSlash(rel)), Options{}).Deps {
			out[d.Name] = d
		}
		return out
	}
	check("assigned twice in the file itself", read(map[string]string{"build.gradle": twice + deps}, "build.gradle"))
	check("assigned twice in the file above", read(map[string]string{"settings.gradle": "include 'app'\n", "build.gradle": twice, "app/build.gradle": deps}, "app/build.gradle"))
	check("assigned twice in a subprojects block above", read(map[string]string{"settings.gradle": "include 'app'\n",
		"build.gradle": "subprojects {\n  ext.v = '1.0'\n  ext.v = '2.0'\n  ext.once = '3.0'\n}\n", "app/build.gradle": deps}, "app/build.gradle"))
}
