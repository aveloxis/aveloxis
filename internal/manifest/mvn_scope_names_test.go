// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The scopes of a Maven dependency, one by one. Maven 3.10.3 names the six
// it accepts in the warning it gives for any other:
//
//	'dependencies.dependency.scope' for s1:lib:jar must be one of
//	[provided, compile, compile-only, runtime, test, system] but is 'bogus'.
//
// What it does with each was read from three places, offline: the line it
// logs for the dependency (`mvn -o -X test-compile`: "s1:lib:jar:1.0
// [compile-only]"), the -classpath it hands javac for the main and the test
// sources, and the Class-Path that maven-jar-plugin 3.5.1 writes into the
// module's manifest when asked (addClasspath), which is the project's
// runtime classpath as Maven gives it to a plugin. For a module with one
// dependency at each scope:
//
//	scope         logged          javac, main and test   the jar's Class-Path
//	compile       [compile]       on both                listed
//	runtime       [runtime]       (not probed)           listed
//	provided      [provided]      on both                not listed
//	compile-only  [compile-only]  on both                not listed
//	test          [test]          (test only)            not listed
//	system        [system]        on both                not listed
//
// Not observed: a run of the built program, and what a packaging plugin
// (war, shade, assembly) does with any of them.

func TestEachMavenScopeIsStoredAsDecided(t *testing.T) {
	for _, c := range []struct {
		scope, want, why string
	}{
		{"", model.ScopeRuntime, "none written is compile"},
		{"compile", model.ScopeRuntime, "on every classpath"},
		{"runtime", model.ScopeRuntime, "on the runtime classpath"},
		{"provided", model.ScopeBuild, "compiled against, supplied by whoever runs the program"},
		{"compile-only", model.ScopeBuild, "as provided is: compiled against, and not on the runtime classpath Maven gives the jar plugin"},
		{"test", model.ScopeTest, "the tests' alone"},
		// Not decided: it falls with every text that has no arm of its own.
		{"system", model.ScopeRuntime, "a jar at a path of the machine: stored as it always was, toward showing it"},
		// Not scopes to Maven, which warns and builds on (it logs the text
		// as written: "[test-only]", "[none]", "[bogus]", "[Compile-Only]").
		{"test-only", model.ScopeRuntime, "not a scope Maven 3.10.3 accepts"},
		{"test-runtime", model.ScopeRuntime, "not a scope Maven 3.10.3 accepts"},
		{"none", model.ScopeRuntime, "not a scope Maven 3.10.3 accepts"},
		{"bogus", model.ScopeRuntime, "not a scope Maven 3.10.3 accepts"},
		{"Compile-Only", model.ScopeRuntime, "Maven compares the scope as written: must be one of [...] but is 'Compile-Only'"},
		{"PROVIDED", model.ScopeRuntime, "as written, too"},
		{"compile only", model.ScopeRuntime, "no scope"},
		{"${s}", model.ScopeRuntime, "a reference nothing set is no scope"},
	} {
		if got := mvnRowScope(c.scope, false); got != c.want {
			t.Errorf("scope %q is stored as %q, want %q (%s)", c.scope, got, c.want, c.why)
		}
		// A plugin's own dependency is build tooling whatever it writes.
		if got := mvnRowScope(c.scope, true); got != model.ScopeBuild {
			t.Errorf("scope %q of a plugin's dependency is stored as %q, want %q", c.scope, got, model.ScopeBuild)
		}
	}
}

// compile-only in every place a scope is read from: the dependency's own
// <scope>, padded as an XML writer may pad it, written with a property, and
// given by the dependencyManagement entry that manages a dependency that
// writes none. Each "maven" is Maven 3.10.3's line for s1:lib under app.
// The dependency is on another module of the same build, and Maven hands
// javac that module's target/classes: it is taken from the build, as a
// provided one is.
func TestMavensCompileOnlyScopeIsBuildToolingWhereverItIsRead(t *testing.T) {
	const compileOnly = "<scope>compile-only</scope>"
	lib := func(inner string) string { return edgeDep("s1", "lib", inner) }
	for _, c := range []struct {
		name, maven       string
		rootBody, appBody string
		wantType          string
		marked            bool
	}{
		{name: "written", maven: "s1:lib:jar:1.0 [compile-only]",
			appBody: edgeDeps(lib(scopeV + compileOnly)), wantType: model.ScopeBuild, marked: true},
		{name: "written with white space around it", maven: "s1:lib:jar:1.0 [compile-only]",
			appBody: edgeDeps(lib(scopeV + "<scope> compile-only\n  </scope>")), wantType: model.ScopeBuild, marked: true},
		{name: "written with a property of the pom", maven: "s1:lib:jar:1.0 [compile-only]",
			appBody: "<properties><s>compile-only</s></properties>" + edgeDeps(lib(scopeV+"<scope>${s}</scope>")), wantType: model.ScopeBuild, marked: true},
		{name: "managed, the dependency writes no version", maven: "s1:lib:jar:1.0 [compile-only]",
			rootBody: edgeManaged(lib(scopeV + compileOnly)), appBody: edgeDeps(lib("")), wantType: model.ScopeBuild, marked: true},
		{name: "managed by an entry with no version, the dependency writes its version", maven: "s1:lib:jar:1.0 [compile-only]",
			rootBody: edgeManaged(lib(compileOnly)), appBody: edgeDeps(lib(scopeV)), wantType: model.ScopeBuild, marked: true},
		// Beside it, what must not move: the scope Maven compares as
		// written, and the scopes that are no scopes.
		{name: "written in another case", maven: "s1:lib:jar:1.0 [Compile-Only], with the warning: must be one of [provided, compile, compile-only, runtime, test, system] but is 'Compile-Only'",
			appBody: edgeDeps(lib(scopeV + "<scope>Compile-Only</scope>")), wantType: model.ScopeRuntime, marked: true},
		{name: "test-only, which is no scope", maven: "s1:lib:jar:1.0 [test-only], with the warning: ... but is 'test-only'",
			appBody: edgeDeps(lib(scopeV + "<scope>test-only</scope>")), wantType: model.ScopeRuntime, marked: true},
		{name: "none, which is no scope", maven: "s1:lib:jar:1.0 [none], with the warning: ... but is 'none'",
			appBody: edgeDeps(lib(scopeV + "<scope>none</scope>")), wantType: model.ScopeRuntime, marked: true},
		{name: "bogus, which is no scope", maven: "s1:lib:jar:1.0 [bogus], with the warning: ... but is 'bogus'",
			appBody: edgeDeps(lib(scopeV + "<scope>bogus</scope>")), wantType: model.ScopeRuntime, marked: true},
		{name: "runtime", maven: "s1:lib:jar:1.0 [runtime]",
			appBody: edgeDeps(lib(scopeV + "<scope>runtime</scope>")), wantType: model.ScopeRuntime, marked: true},
		{name: "provided", maven: "s1:lib:jar:1.0 [provided]",
			appBody: edgeDeps(lib(scopeV + "<scope>provided</scope>")), wantType: model.ScopeBuild, marked: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, c.rootBody),
				"lib/pom.xml": edgeModule("s1", "lib", ""),
				"app/pom.xml": edgeModule("s1", "app", c.appBody),
			})
			row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
			if row.Version != "1.0" || row.VersionReason != "" {
				t.Fatalf("app's row for lib is %+v; want it at 1.0 (Maven: %s)", row, c.maven)
			}
			if row.Type != c.wantType {
				t.Errorf("scope %q, want %q (Maven: %s)", row.Type, c.wantType, c.maven)
			}
			if got := row.BuiltByTheRepository(); got != c.marked {
				t.Errorf("taken for a module of the build = %v, want %v (Maven: %s)", got, c.marked, c.maven)
			}
			// The stages written out literally read the scope by the same
			// rule: there is one.
			literalCompare(t, root, []string{"app/pom.xml", "lib/pom.xml", "pom.xml"}, nil, c.name)
		})
	}
}

// The entry itself is a row where its tree is not read whole, and a row
// has the scope it writes: an entry at compile-only is build tooling, as
// one at provided is.
func TestAnEntryAtCompileOnlyIsBuildTooling(t *testing.T) {
	for _, c := range []struct{ scope, want string }{
		{"compile-only", model.ScopeBuild},
		{"provided", model.ScopeBuild},
		{"test", model.ScopeTest},
		{"runtime", model.ScopeRuntime},
	} {
		root := writeTree(t, map[string]string{
			"pom.xml": edgeAlone("s1", "root", edgePom+edgeManaged(edgeDep("g", "m", "<version>2</version><scope>"+c.scope+"</scope>"))),
		})
		entries := 0
		for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
			if d.Name == "g:m" && d.ManagedEntry {
				entries++
				if d.Type != c.want {
					t.Errorf("an entry at %s is stored as %q, want %q", c.scope, d.Type, c.want)
				}
			}
		}
		if entries != 1 {
			t.Fatalf("%d entry rows for g:m at %s, want one (the fixture moved)", entries, c.scope)
		}
	}
}

// Two builds that write one dependency's scope with a property, provided
// on one command line and compile-only on the other, give it two scopes
// that are stored alike: the row is build tooling, and keeps its version.
// (Maven 3.10.3: "s1:lib:jar:1.0 [provided]" with -Ds=provided,
// "s1:lib:jar:1.0 [compile-only]" with -Ds=compile-only.) Beside it, two
// builds that give test and compile-only, which are not stored alike: the
// scope is not decided, and the row has the scope of the text as written.
func TestTwoBuildsThatGiveProvidedAndCompileOnlyAgreeOnBuildTooling(t *testing.T) {
	top2 := edgeHead + `<groupId>s1</groupId><artifactId>top2</artifactId><version>1.0</version>` + edgePom +
		`<modules><module>../lib</module><module>../app</module></modules></project>`
	for _, c := range []struct {
		name, first, second, want string
	}{
		{"provided and compile-only", "provided", "compile-only", model.ScopeBuild},
		{"compile-only and provided", "compile-only", "provided", model.ScopeBuild},
		{"test and compile-only", "test", "compile-only", model.ScopeRuntime},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":                edgeRoot("s1", []string{"lib", "app"}, ""),
				".mvn/maven.config":      "-Ds=" + c.first + "\n",
				"top2/pom.xml":           top2,
				"top2/.mvn/maven.config": "-Ds=" + c.second + "\n",
				"lib/pom.xml":            edgeModule("s1", "lib", ""),
				"app/pom.xml":            edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV+"<scope>${s}</scope>"))),
			})
			row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
			if row.Version != "1.0" || row.VersionReason != "" {
				t.Fatalf("app's row for lib is %+v; want its version kept", row)
			}
			if row.Type != c.want {
				t.Errorf("scope %q, want %q", row.Type, c.want)
			}
		})
	}
}
