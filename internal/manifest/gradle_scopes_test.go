// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.29.277: whose property a name is in a Gradle build (gradleBuild.lookup,
// gradleTree.at). The rules are the ones the build-tool harness saw Gradle
// 9.9.1 follow (build_tools_gradle_test.go); these tests pin the reader to
// them with no tool, in every run of the package.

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
		// Gradle's one pass: the last assignment before the use.
		"a value assigned twice before its use":                    {"2.0"},
		"a value assigned twice in the root, read by a subproject": {"2.0"},
		"allprojects assigns, then the root's own ext":             {"2.0", "4.0"},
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
			// Gradle runs the file once, top to bottom: the last assignment
			// before the use is the value (0.29.294; until then no version
			// and value_not_read).
			if d := got[name]; d.Version != "2.0" || d.VersionReason != "" {
				t.Errorf("%s: %s at %q (%q), want 2.0, the last assignment before the use", where, name, d.Version, d.VersionReason)
			}
		}
		if d := got["g:once"]; d.Version != "3.0" || d.VersionReason != "" {
			t.Errorf("%s: g:once at %q (%q), want 3.0", where, d.Version, d.VersionReason)
		}
		// A name nothing assigns, and a dependency with no version, are not
		// "assigned twice": no reason is made up for them.
		// A name nothing assigns has no version and says so (0.29.294,
		// review 46 L1: a row with no version carries a reason); a
		// dependency written with no version has none and no reason.
		if d := got["g:unknown"]; d.Version != "" || d.VersionReason != model.VersionReasonValueNotRead {
			t.Errorf("%s: g:unknown at %q (%q), want no version and value_not_read", where, d.Version, d.VersionReason)
		}
		if d := got["g:none"]; d.Version != "" || d.VersionReason != "" {
			t.Errorf("%s: g:none at %q (%q), want no version and no reason", where, d.Version, d.VersionReason)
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
