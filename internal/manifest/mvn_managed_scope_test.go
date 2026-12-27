// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The scope a dependencyManagement entry gives. Maven's effective model
// gives a dependency its own <scope> when it writes one (an empty one
// included), otherwise the scope of the ONE entry that manages it (the
// entry that would give it a version: group, artifact, type and classifier),
// otherwise compile. The row's scope and the reactor mark follow that
// wherever the reader reads the entry.
//
// Every expectation below is Maven's answer: Maven 3.10.3, offline, a
// private local repository holding none of the build's artifacts, `mvn -o -X
// test-compile` on a reactor of root (the parent), lib and app (and the
// BOMs named), where app depends on s1:lib:1.0. The debug log prints app's
// dependencies with the scope the effective model gives each, as in
//
//	[DEBUG] s1:app:jar:1.0
//	[DEBUG] \- s1:lib:jar:1.0 [test]
//
// and that bracket is quoted for each case. A build that ends in "Could not
// resolve dependencies" for lib did not take it from the reactor.

const scopeV = "<version>1.0</version>"

// scopeTree is the reactor of the cases: the root with rootExtra inside it
// and rootProps among its properties, lib, the modules given, and app with
// appExtra inside it and one dependency on lib holding appDep.
func scopeTree(rootExtra, rootProps, appExtra, appDep string, more map[string]string) map[string]string {
	modules := []string{"lib"}
	for rel := range more {
		modules = append(modules, strings.TrimSuffix(rel, "/pom.xml"))
	}
	modules = append(modules, "app")
	files := map[string]string{
		"pom.xml":     edgeRoot("s1", modules, "<properties>"+rootProps+"</properties>"+rootExtra),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", appExtra+edgeDeps(edgeDep("s1", "lib", appDep))),
	}
	for rel, body := range more {
		files[rel] = body
	}
	return files
}

// scopeBOM is a BOM of the build (no parent) that manages lib with inner.
func scopeBOM(artifact, props, inner string) string {
	return edgeAlone("s1", artifact, edgePom+"<properties>"+props+"</properties>"+edgeManaged(edgeDep("s1", "lib", inner)))
}

// scopeDependency is the one row of the pom at rel for the dependency named
// (its dependencyManagement entry of the same name, when it has one, is
// another row).
func scopeDependency(t *testing.T, root, rel, name string) model.LibyearDep {
	t.Helper()
	d := NewWalk(root, nil).Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	if d.Failure != nil {
		t.Fatalf("%s: %v", rel, d.Failure)
	}
	var found []model.LibyearDep
	for _, dep := range d.Deps {
		if dep.Name == name && !dep.ManagedEntry {
			found = append(found, dep)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%s has %d dependency rows for %s, want one: %+v", rel, len(found), name, d.Deps)
	}
	return found[0]
}

func TestAManagedScopeIsTheScopeOfADependencyThatWritesNone(t *testing.T) {
	const test, provided, system = "<scope>test</scope>", "<scope>provided</scope>", "<scope>system</scope><systemPath>${project.basedir}/nosuch.jar</systemPath>"
	lib := func(inner string) string { return edgeManaged(edgeDep("s1", "lib", inner)) }
	imports := func(artifacts ...string) string {
		var list []string
		for _, a := range artifacts {
			list = append(list, edgeDep("s1", a, edgeImport))
		}
		return edgeManaged(list...)
	}
	defaultProfile := func(body string) string {
		return "<profiles><profile><id>p</id><activation><activeByDefault>true</activeByDefault></activation>" + body + "</profile></profiles>"
	}
	for _, c := range []struct {
		name string
		// maven is the scope Maven's debug log gives lib under app.
		maven                                  string
		rootExtra, rootProps, appExtra, appDep string
		more                                   map[string]string
		// wantType is the row's scope (model.Scope*), and marked whether
		// the row is taken for a module of the build: lib is one, at 1.0.
		wantType string
		marked   bool
	}{
		{name: "no entry manages it", maven: "[compile]", appDep: scopeV, wantType: model.ScopeRuntime, marked: true},
		{name: "managed test, the dependency writes no version", maven: "[test]",
			rootExtra: lib(scopeV + test), wantType: model.ScopeTest, marked: true},
		{name: "managed test, the dependency writes its version", maven: "[test]",
			rootExtra: lib(scopeV + test), appDep: scopeV, wantType: model.ScopeTest, marked: true},
		{name: "managed test, the dependency writes compile", maven: "[compile]",
			rootExtra: lib(scopeV + test), appDep: "<scope>compile</scope>", wantType: model.ScopeRuntime, marked: true},
		{name: "managed test, the dependency writes an empty scope", maven: "[compile]",
			rootExtra: lib(scopeV + test), appDep: "<scope></scope>", wantType: model.ScopeRuntime, marked: true},
		{name: "managed test, the dependency writes an empty scope element", maven: "[compile]",
			rootExtra: lib(scopeV + test), appDep: "<scope/>", wantType: model.ScopeRuntime, marked: true},
		{name: "managed provided", maven: "[provided]",
			rootExtra: lib(scopeV + provided), wantType: model.ScopeBuild, marked: true},
		{name: "managed runtime", maven: "[runtime]",
			rootExtra: lib(scopeV + "<scope>runtime</scope>"), wantType: model.ScopeRuntime, marked: true},
		{name: "a managed scope written as a property the pom sets", maven: "[test]",
			rootExtra: lib(scopeV + "<scope>${s}</scope>"), rootProps: "<s>test</s>", wantType: model.ScopeTest, marked: true},
		{name: "the parent's scope property, which the child sets otherwise", maven: "[provided]",
			rootExtra: lib(scopeV + "<scope>${s}</scope>"), rootProps: "<s>test</s>", appExtra: "<properties><s>provided</s></properties>",
			wantType: model.ScopeBuild, marked: true},
		// The management key holds the type and the classifier.
		{name: "an entry for the pom does not manage the jar", maven: "[compile]",
			rootExtra: lib(scopeV + "<type>pom</type>" + test), appDep: scopeV, wantType: model.ScopeRuntime, marked: true},
		{name: "an entry with a classifier does not manage the jar", maven: "[compile]",
			rootExtra: lib(scopeV + "<classifier>x</classifier>" + test), appDep: scopeV, wantType: model.ScopeRuntime, marked: true},
		{name: "an entry for the pom manages a request for the pom", maven: "[test] (s1:lib:pom:1.0)",
			rootExtra: lib(scopeV + "<type>pom</type>" + test), appDep: "<type>pom</type>", wantType: model.ScopeTest, marked: true},
		// Where the entry is.
		{name: "the declaring pom's own entry", maven: "[test]",
			appExtra: lib(scopeV + test), wantType: model.ScopeTest, marked: true},
		{name: "an entry of a BOM the pom imports", maven: "[test]",
			appExtra: imports("bom"), more: map[string]string{"bom/pom.xml": scopeBOM("bom", "", scopeV+test)},
			wantType: model.ScopeTest, marked: true},
		{name: "an entry of a BOM the pom imports, the dependency writes its version", maven: "[test]",
			appExtra: imports("bom"), appDep: scopeV, more: map[string]string{"bom/pom.xml": scopeBOM("bom", "", scopeV+test)},
			wantType: model.ScopeTest, marked: true},
		// The entry manages another version: the dependency keeps its own
		// version and takes the entry's scope ("s1:lib:jar:1.0 [test]").
		{name: "an entry of another version, the dependency writes its version", maven: "[test]",
			rootExtra: lib("<version>0.9</version>" + test), appDep: scopeV, wantType: model.ScopeTest, marked: true},
		{name: "an entry of a BOM the parent imports", maven: "[test]",
			rootExtra: imports("bom"), more: map[string]string{"bom/pom.xml": scopeBOM("bom", "", scopeV+test)},
			wantType: model.ScopeTest, marked: true},
		{name: "a BOM's scope property is the BOM's own", maven: "[test]",
			appExtra: "<properties><s>provided</s></properties>" + imports("bom"),
			more:     map[string]string{"bom/pom.xml": scopeBOM("bom", "<s>test</s>", scopeV+"<scope>${s}</scope>")},
			wantType: model.ScopeTest, marked: true},
		{name: "an entry of a profile that is on by default", maven: "[test]",
			rootExtra: defaultProfile(lib(scopeV + test)), wantType: model.ScopeTest, marked: true},
		// One entry manages a dependency, whole: an entry nearer by, or
		// earlier, that writes no scope leaves the scope at compile.
		{name: "the pom's own entry stands before a BOM's", maven: "[compile]",
			appExtra: edgeManaged(edgeDep("s1", "lib", scopeV), edgeDep("s1", "bom", edgeImport)),
			more:     map[string]string{"bom/pom.xml": scopeBOM("bom", "", scopeV+test)},
			wantType: model.ScopeRuntime, marked: true},
		{name: "the child's entry takes the place of the parent's", maven: "[compile]",
			rootExtra: lib(scopeV + test), appExtra: lib(scopeV), wantType: model.ScopeRuntime, marked: true},
		{name: "the first of two BOMs manages it", maven: "[compile]",
			appExtra: imports("bom1", "bom2"),
			more: map[string]string{"bom1/pom.xml": scopeBOM("bom1", "", scopeV),
				"bom2/pom.xml": scopeBOM("bom2", "", scopeV+test)},
			wantType: model.ScopeRuntime, marked: true},
		// A system dependency is read from its systemPath, never from the
		// reactor: both builds end "Could not resolve dependencies for
		// project s1:app:jar:1.0", the path not being there.
		{name: "managed system, the dependency writes no version", maven: "[system]",
			rootExtra: lib(scopeV + system), wantType: model.ScopeRuntime, marked: false},
		{name: "managed system, the dependency writes its version", maven: "[system]",
			rootExtra: lib(scopeV + system), appDep: scopeV, wantType: model.ScopeRuntime, marked: false},
		// An entry that cannot say at what version (it writes none, or one
		// with a property nothing sets) still manages the dependency, and
		// gives its scope to a dependency that writes its own version.
		{name: "an entry with no version, the dependency writes its version", maven: "[test]",
			rootExtra: lib(test), appDep: scopeV, wantType: model.ScopeTest, marked: true},
		{name: "an entry whose version nothing sets, the dependency writes its version", maven: "[test]",
			rootExtra: lib("<version>${nope}</version>" + test), appDep: scopeV, wantType: model.ScopeTest, marked: true},
		{name: "an entry with no version at provided, the dependency writes its version", maven: "[provided]",
			rootExtra: lib(provided), appDep: scopeV, wantType: model.ScopeBuild, marked: true},
		{name: "a system entry with no version, the dependency writes its version", maven: "[system]",
			rootExtra: lib(system), appDep: scopeV, wantType: model.ScopeRuntime, marked: false},
		// Such an entry stands before a BOM's, version and scope: the
		// dependency takes the nearer entry's scope, which is none.
		{name: "an entry with no version and no scope stands before a BOM's", maven: "[compile]",
			appExtra: edgeManaged(edgeDep("s1", "lib", ""), edgeDep("s1", "bom", edgeImport)), appDep: scopeV,
			more:     map[string]string{"bom/pom.xml": scopeBOM("bom", "", scopeV+test)},
			wantType: model.ScopeRuntime, marked: true},
		// An entry of scope import that is no BOM import (its type is jar)
		// gives that scope, and Maven takes lib from the reactor.
		{name: "managed import on a jar entry", maven: "[import]",
			rootExtra: lib(scopeV + "<scope>import</scope>"), wantType: model.ScopeRuntime, marked: true},
		// A scope that stays a reference is no scope: Maven refuses the
		// build ("Invalid Collect Request: ... [s1:lib:jar:1.0
		// (${unset})]"). The row keeps the scope it had, and is not taken
		// for a module of the build: its scope is not decided.
		{name: "a managed scope written as a property nothing sets", maven: "(build refused)",
			rootExtra: lib(scopeV + "<scope>${unset}</scope>"), wantType: model.ScopeRuntime, marked: false},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, scopeTree(c.rootExtra, c.rootProps, c.appExtra, c.appDep, c.more))
			row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
			if row.Version != "1.0" {
				t.Fatalf("app's row for lib is %+v; the case needs its version decided", row)
			}
			if row.Type != c.wantType {
				t.Errorf("scope %q, want %q (Maven: %s)", row.Type, c.wantType, c.maven)
			}
			if got := row.BuiltByTheRepository(); got != c.marked {
				t.Errorf("taken for a module of the build = %v (ReactorVersion %q), want %v (Maven: %s)", got, row.ReactorVersion, c.marked, c.maven)
			}
		})
	}
}

// A dependency of a profile takes the managed scope as any other: with the
// profile on (activeByDefault), Maven's log gives "s1:lib:jar:1.0 [test]".
// The same declaration in a profile that is off is valued as if the profile
// were on, as every row of such a profile is.
func TestAManagedScopeReachesADependencyOfAProfile(t *testing.T) {
	for _, activation := range []string{"<activation><activeByDefault>true</activeByDefault></activation>", ""} {
		root := writeTree(t, map[string]string{
			"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))),
			"lib/pom.xml": edgeModule("s1", "lib", ""),
			"app/pom.xml": edgeModule("s1", "app", "<profiles><profile><id>p</id>"+activation+edgeDeps(edgeDep("s1", "lib", ""))+"</profile></profiles>"),
		})
		row := rowOf(t, reactorRows(t, root, "app/pom.xml"), "s1:lib")
		if row.Version != "1.0" {
			t.Fatalf("activation %q: the row is %+v (the fixture moved)", activation, row)
		}
		if row.Type != model.ScopeTest || !row.BuiltByTheRepository() {
			t.Errorf("activation %q: scope %q, marked %v; want test and marked", activation, row.Type, row.BuiltByTheRepository())
		}
	}
}

// What management does not reach: an entry of dependencyManagement is no
// dependency (its row keeps the scope it writes), and a plugin's own
// dependency is build tooling whatever the project manages.
func TestAManagedScopeIsGivenToADependencyOnly(t *testing.T) {
	plugin := "<build><plugins><plugin><groupId>org.x</groupId><artifactId>p</artifactId><version>1</version>" +
		edgeDeps(edgeDep("s1", "lib", scopeV)) + "</plugin></plugins></build>"
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", plugin),
	})
	if row := rowOf(t, reactorRows(t, root, "app/pom.xml"), "s1:lib"); row.Type != model.ScopeBuild {
		t.Errorf("a plugin's dependency has scope %q, want build", row.Type)
	}
	entry := rowOf(t, reactorRows(t, root, "pom.xml"), "s1:lib")
	if !entry.ManagedEntry || entry.Type != model.ScopeTest {
		t.Errorf("the entry's own row: %+v; want a managed entry of scope test, as written", entry)
	}
}

// An entry of a pom fetched from a repository carries no scope here: the
// stored extract of a fetched pom keeps a scope only for an entry that may
// be an import (its type or scope written with a reference), and its shape
// is not changed for this. The dependency such an entry manages keeps the
// scope it had before the managed scope was read (compile), where Maven
// would give it the entry's. A known difference, in
// docs/architecture/analysis.md.
func TestAManagedScopeOfAFetchedPomIsNotRead(t *testing.T) {
	parent, err := ParseRemotePom(edgeHead + `<groupId>far</groupId><artifactId>parent</artifactId><version>1</version><packaging>pom</packaging>` +
		edgeManaged(edgeDep("g", "m", "<version>2.0</version><scope>test</scope>")) + `</project>`)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range append(append([]RemoteManaged(nil), parent.Raw.Managed...), parent.Managed...) {
		if e.Scope != "" {
			t.Fatalf("the stored extract keeps the scope %q of an entry that is no import: its shape changed", e.Scope)
		}
	}
	src := &fakePoms{poms: map[string]*RemotePom{"far:parent:1": parent}}
	deps := remoteDeps(t, src, map[string]string{
		"pom.xml": edgeHead + `<parent><groupId>far</groupId><artifactId>parent</artifactId><version>1</version><relativePath/></parent>
<artifactId>app</artifactId>` + edgeDeps(edgeDep("g", "m", "")) + `</project>`,
	}, "pom.xml")
	m := deps["g:m"]
	if m.Version != "2.0" || m.VersionSource != SourceManaged {
		t.Fatalf("the fetched parent's entry did not manage the version: %+v (the fixture moved)", m)
	}
	if m.Type != model.ScopeRuntime {
		t.Errorf("scope %q; the scope of a fetched pom's entry is not kept, so the row stays at compile (runtime)", m.Type)
	}
}

// A pom two builds read, each of which gives the managed scope a value of
// its own (-Ds): the version every build gives is kept, whatever the scopes
// are, and the row's scope is the managed one only where the builds agree.
// The row is taken for a module of the build only when every build takes it
// from the reactor: one that reads it from a systemPath does not.
//
// This is a test of how the readings of two builds are joined, not of one
// build: what Maven makes of each scope is in the cases above. (The entry
// carries a systemPath for the build that says system; Maven refuses one
// beside any other scope, so no single tree here is a build to run.)
func TestAManagedScopeThatBuildsDisagreeOnWithholdsNoVersion(t *testing.T) {
	other := strings.Replace(strings.Replace(reactorParent, "<modules><module>a</module><module>b</module></modules>",
		"<modules><module>../a</module><module>../b</module></modules>", 1),
		"<artifactId>parent</artifactId>", "<artifactId>other</artifactId>", 1)
	// b's own entry manages a at ${s}; b is built by both roots.
	b := reactorModuleBDeclaring("", "")
	b = strings.Replace(b, "<dependencies>", edgeManaged(edgeDep("org.example.reactorprobe", "a",
		"<version>${project.version}</version><scope>${s}</scope><systemPath>${project.basedir}/a.jar</systemPath>"))+"<dependencies>", 1)
	for _, c := range []struct {
		name, here, there, wantType string
		marked                      bool
	}{
		{"test in both builds", "-Ds=test\n", "-Ds=test\n", model.ScopeTest, true},
		{"test in one build, provided in the other", "-Ds=test\n", "-Ds=provided\n", model.ScopeRuntime, true},
		{"provided in one build, test in the other", "-Ds=provided\n", "-Ds=test\n", model.ScopeRuntime, true},
		{"compile in one build, system in the other", "-Ds=compile\n", "-Ds=system\n", model.ScopeRuntime, false},
		{"system in one build, compile in the other", "-Ds=system\n", "-Ds=compile\n", model.ScopeRuntime, false},
		{"system in both builds", "-Ds=system\n", "-Ds=system\n", model.ScopeRuntime, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":                 reactorParent,
				".mvn/maven.config":       c.here,
				"a/pom.xml":               reactorModuleA,
				"b/pom.xml":               b,
				"other/pom.xml":           other,
				"other/.mvn/maven.config": c.there,
			})
			var row *model.LibyearDep
			for _, d := range NewWalk(root, nil).Read(root+"/b/pom.xml", Options{}).Deps {
				if d.Name == reactorA && !d.ManagedEntry {
					row = &d
				}
			}
			if row == nil {
				t.Fatal("no row for b's dependency on a (the fixture moved)")
			}
			if row.Version != "1.0-SNAPSHOT" || row.VersionReason != "" {
				t.Fatalf("version %q (reason %q): the builds' scopes withheld a version every build gives", row.Version, row.VersionReason)
			}
			if row.Type != c.wantType {
				t.Errorf("scope %q, want %q", row.Type, c.wantType)
			}
			if got := row.BuiltByTheRepository(); got != c.marked {
				t.Errorf("marked = %v (ReactorVersion %q), want %v", got, row.ReactorVersion, c.marked)
			}
		})
	}
}

// A managed scope that a profile whose state is not known may change is
// not decided: the row keeps the scope it had and is not taken for a module
// of the build (as a kind such a profile may change is not).
func TestAManagedScopeAProfileOfUnknownStateMayChangeIsNotDecided(t *testing.T) {
	maybe := `<profiles><profile><id>p</id><activation><property><name>env.MAYBE</name></property></activation>
    <properties><s>system</s></properties></profile></profiles>`
	root := writeTree(t, map[string]string{
		"pom.xml": edgeRoot("s1", []string{"lib", "app"}, "<properties><s>compile</s></properties>"+
			edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>${s}</scope>"))+maybe),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV))),
	})
	row := rowOf(t, reactorRows(t, root, "app/pom.xml"), "s1:lib")
	if row.Version != "1.0" {
		t.Fatalf("the row is %+v; the case needs its version decided", row)
	}
	if row.Type != model.ScopeRuntime {
		t.Errorf("scope %q; a managed scope that is not decided leaves the row as it was", row.Type)
	}
	if row.BuiltByTheRepository() {
		t.Errorf("marked (ReactorVersion %q) though the managed scope may be system", row.ReactorVersion)
	}
}

// The pom's own declaration that a profile of unknown state declares too
// may be replaced whole by the profile's, scope and all: no managed scope
// is given to it, and it stays as it was read before.
func TestAManagedScopeIsNotGivenToADeclarationAProfileMayReplace(t *testing.T) {
	maybe := `<profiles><profile><id>p</id><activation><property><name>env.MAYBE</name></property></activation>` +
		edgeDeps(edgeDep("s1", "lib", "<scope>compile</scope>")) + `</profile></profiles>`
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV))+maybe),
	})
	var own []model.LibyearDep
	for _, d := range NewWalk(root, nil).Read(root+"/app/pom.xml", Options{}).Deps {
		if d.Name == "s1:lib" {
			own = append(own, d)
		}
	}
	if len(own) != 2 {
		t.Fatalf("rows for lib: %+v; want the pom's and the profile's (the fixture moved)", own)
	}
	if own[0].Type != model.ScopeRuntime {
		t.Errorf("the pom's own declaration has scope %q; the profile may put a declaration of compile scope in its place", own[0].Type)
	}
}

// A profile whose state is not known holds an entry for the same dependency
// at the same version and another scope: it would take the place of the
// pom's entry, so the version is the same either way and the scope is not
// decided. The row keeps its version and the scope it had, and is not taken
// for a module of the build (the profile's scope is system).
func TestAManagedScopeAProfileOfUnknownStateMayReplaceIsNotDecided(t *testing.T) {
	maybe := `<profiles><profile><id>p</id><activation><property><name>env.MAYBE</name></property></activation>` +
		edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>system</scope><systemPath>${project.basedir}/lib.jar</systemPath>")) + `</profile></profiles>`
	for _, appDep := range []string{"", scopeV} {
		root := writeTree(t, map[string]string{
			"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV))+maybe),
			"lib/pom.xml": edgeModule("s1", "lib", ""),
			"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", appDep))),
		})
		row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
		if row.Version != "1.0" || row.VersionReason != "" {
			t.Fatalf("dependency %q: version %q (reason %q); both entries manage it at 1.0", appDep, row.Version, row.VersionReason)
		}
		if row.Type != model.ScopeRuntime {
			t.Errorf("dependency %q: scope %q; a scope that is not decided leaves the row as it was", appDep, row.Type)
		}
		if row.BuiltByTheRepository() {
			t.Errorf("dependency %q: marked (ReactorVersion %q) though the profile's entry is of scope system", appDep, row.ReactorVersion)
		}
	}
}

// An import that a profile of unknown state may replace with another: each
// way the import may be manages the dependency at the same version, one
// with no scope and one at scope system. The version every way gives is
// the version; the scope is not decided, and the row is not taken for a
// module of the build.
func TestAManagedScopeThatTheWaysOfAnImportDisagreeOnIsNotDecided(t *testing.T) {
	bom := func(version, scope string) string {
		return edgeHead + `<groupId>s1</groupId><artifactId>bom</artifactId><version>` + version + `</version>` + edgePom +
			edgeManaged(edgeDep("s1", "lib", scopeV+scope)) + `</project>`
	}
	imp := func(version string) string {
		return edgeDep("s1", "bom", "<version>"+version+"</version><type>pom</type><scope>import</scope>")
	}
	maybe := `<profiles><profile><id>p</id><activation><property><name>env.MAYBE</name></property></activation>` +
		edgeManaged(imp("2")) + `</profile></profiles>`
	for _, c := range []struct {
		name, other string
		wantType    string
		marked      bool
	}{
		// The control: both ways give one scope, and it is the row's.
		{"both ways at test", "<scope>test</scope>", model.ScopeTest, true},
		{"one way at test, the other at system", "<scope>system</scope><systemPath>${project.basedir}/lib.jar</systemPath>", model.ScopeRuntime, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":      edgeRoot("s1", []string{"lib", "bom1", "bom2", "app"}, ""),
				"lib/pom.xml":  edgeModule("s1", "lib", ""),
				"bom1/pom.xml": bom("1", "<scope>test</scope>"),
				"bom2/pom.xml": bom("2", c.other),
				"app/pom.xml":  edgeModule("s1", "app", edgeManaged(imp("1"))+edgeDeps(edgeDep("s1", "lib", scopeV))+maybe),
			})
			row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
			if row.Version != "1.0" || row.VersionReason != "" {
				t.Fatalf("version %q (reason %q); the dependency writes 1.0", row.Version, row.VersionReason)
			}
			if row.Type != c.wantType {
				t.Errorf("scope %q, want %q", row.Type, c.wantType)
			}
			if got := row.BuiltByTheRepository(); got != c.marked {
				t.Errorf("marked = %v (ReactorVersion %q), want %v", got, row.ReactorVersion, c.marked)
			}
		})
	}
}

// The same question with the dependency writing no version: the ways give
// one version, which is the row's, whatever their scopes are. A scope the
// ways disagree on withholds no version.
func TestTheWaysOfAnImportThatDisagreeOnAScopeStillGiveTheirVersion(t *testing.T) {
	bom := func(version, scope string) string {
		return edgeHead + `<groupId>s1</groupId><artifactId>bom</artifactId><version>` + version + `</version>` + edgePom +
			edgeManaged(edgeDep("s1", "lib", scopeV+scope)) + `</project>`
	}
	imp := func(version string) string {
		return edgeDep("s1", "bom", "<version>"+version+"</version><type>pom</type><scope>import</scope>")
	}
	maybe := `<profiles><profile><id>p</id><activation><property><name>env.MAYBE</name></property></activation>` +
		edgeManaged(imp("2")) + `</profile></profiles>`
	root := writeTree(t, map[string]string{
		"pom.xml":      edgeRoot("s1", []string{"lib", "bom1", "bom2", "app"}, ""),
		"lib/pom.xml":  edgeModule("s1", "lib", ""),
		"bom1/pom.xml": bom("1", "<scope>test</scope>"),
		"bom2/pom.xml": bom("2", "<scope>provided</scope>"),
		"app/pom.xml":  edgeModule("s1", "app", edgeManaged(imp("1"))+edgeDeps(edgeDep("s1", "lib", ""))+maybe),
	})
	row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
	if row.Version != "1.0" || row.VersionSource != SourceManaged || row.VersionReason != "" {
		t.Errorf("version %q (source %q, reason %q); each way manages it at 1.0", row.Version, row.VersionSource, row.VersionReason)
	}
	if row.Type != model.ScopeRuntime {
		t.Errorf("scope %q; the ways give two scopes, so the row keeps the one it had", row.Type)
	}
}

// Two declarations of the pom that mean one dependency (the second writes
// its type as a property that is jar): Maven files the declarations by what
// they mean and gives the managed entry to the last of them, so the first
// keeps compile, and compile is what the build resolves (Maven's log, with
// the entry at test: "s1:lib:jar:1.0 [compile]"). The first row keeps its
// scope; the second has the entry's.
func TestAManagedScopeIsGivenToTheLastDeclarationThatMeansTheKey(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", "<properties><t>jar</t></properties>"+
			edgeDeps(edgeDep("s1", "lib", scopeV), edgeDep("s1", "lib", scopeV+"<type>${t}</type>"))),
	})
	var rows []model.LibyearDep
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
		if d.Name == "s1:lib" {
			rows = append(rows, d)
		}
	}
	if len(rows) != 2 || rows[0].Version != "1.0" || rows[1].Version != "1.0" {
		t.Fatalf("rows for lib: %+v; want the two declarations at 1.0 (the fixture moved)", rows)
	}
	if rows[0].Type != model.ScopeRuntime {
		t.Errorf("the first declaration has scope %q; Maven gives it no managed entry, and the build resolves lib at compile", rows[0].Type)
	}
	if rows[1].Type != model.ScopeTest {
		t.Errorf("the last declaration has scope %q, want test", rows[1].Type)
	}
}

// The pom's own declaration that a profile which is ON declares too: Maven
// puts the profile's declaration in its place, scope and all (its log: the
// profile writing compile gives "[compile]" under an entry at test; the
// profile writing no scope gives "[test]"). The profile's row has the scope
// Maven gives; the pom's own declaration, which is no declaration of that
// build, keeps the scope it writes.
func TestAManagedScopeIsNotGivenToADeclarationAProfileThatIsOnReplaces(t *testing.T) {
	for _, c := range []struct{ name, profileDep, maven, wantProfileType string }{
		{"the profile writes compile", "<scope>compile</scope>", "[compile]", model.ScopeRuntime},
		{"the profile writes no scope", "", "[test]", model.ScopeTest},
	} {
		root := writeTree(t, map[string]string{
			"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))),
			"lib/pom.xml": edgeModule("s1", "lib", ""),
			"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", ""))+
				"<profiles><profile><id>p</id><activation><activeByDefault>true</activeByDefault></activation>"+
				edgeDeps(edgeDep("s1", "lib", c.profileDep))+"</profile></profiles>"),
		})
		var rows []model.LibyearDep
		for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
			if d.Name == "s1:lib" {
				rows = append(rows, d)
			}
		}
		if len(rows) != 2 {
			t.Fatalf("%s: rows for lib: %+v; want the pom's and the profile's (the fixture moved)", c.name, rows)
		}
		if rows[0].Type != model.ScopeRuntime {
			t.Errorf("%s: the pom's own declaration has scope %q; the profile's is put in its place", c.name, rows[0].Type)
		}
		if rows[1].Type != c.wantProfileType {
			t.Errorf("%s: the profile's declaration has scope %q, want %q (Maven: %s)", c.name, rows[1].Type, c.wantProfileType, c.maven)
		}
	}
}

// Which entry manages a dependency is told by its type and classifier: one
// whose type is not known (a value of the building machine) is given no
// managed scope, though an entry manages the jar of that name.
func TestAManagedScopeIsNotGivenToADependencyWhoseKindIsNotKnown(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV+"<type>${env.AVELOXIS_SCOPE_PROBE_TYPE}</type>"))),
	})
	row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
	if row.Version != "1.0" {
		t.Fatalf("the row is %+v (the fixture moved)", row)
	}
	if row.Type != model.ScopeRuntime {
		t.Errorf("scope %q; the dependency's kind is not known, so which entry manages it is not", row.Type)
	}
}

// An import that could not be obtained stands before the BOM that manages
// the dependency: what the missing BOM says is not known, so which entry
// manages the dependency is not either, and the row keeps the scope it had
// (as a version found past such an import is withheld). The row is still
// taken for a module of the build: a pom that could not be obtained is not
// seen (docs/architecture/analysis.md, known differences).
func TestAManagedScopeBehindAPomThatCouldNotBeObtainedIsNotRead(t *testing.T) {
	gone := edgeDep("far", "gone-bom", edgeImport)
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "bom", "app"}, ""),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"bom/pom.xml": scopeBOM("bom", "", scopeV+"<scope>test</scope>"),
		"app/pom.xml": edgeModule("s1", "app", edgeManaged(gone, edgeDep("s1", "bom", edgeImport))+edgeDeps(edgeDep("s1", "lib", scopeV))),
	})
	row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
	if row.Version != "1.0" {
		t.Fatalf("the row is %+v (the fixture moved)", row)
	}
	if row.Type != model.ScopeRuntime {
		t.Errorf("scope %q; the BOM before the one that manages it could not be obtained", row.Type)
	}
	if !row.BuiltByTheRepository() {
		t.Errorf("not marked: a pom that could not be obtained keeps no dependency from the build's own")
	}
	// The control: without the missing import the entry is read.
	root = writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "bom", "app"}, ""),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"bom/pom.xml": scopeBOM("bom", "", scopeV+"<scope>test</scope>"),
		"app/pom.xml": edgeModule("s1", "app", edgeManaged(edgeDep("s1", "bom", edgeImport))+edgeDeps(edgeDep("s1", "lib", scopeV))),
	})
	if row := scopeDependency(t, root, "app/pom.xml", "s1:lib"); row.Type != model.ScopeTest {
		t.Errorf("control: scope %q, want test", row.Type)
	}
}

// An entry of a profile that is off is a row of its own, with the scope it
// writes: it is no dependency, and takes no scope from the pom's entry for
// the same key.
func TestAnEntryOfAProfileTakesNoManagedScope(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml": edgeRoot("s1", []string{"lib"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))+
			"<profiles><profile><id>q</id>"+edgeManaged(edgeDep("s1", "lib", "<version>2.0</version>"))+"</profile></profiles>"),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
	})
	var entries []model.LibyearDep
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		if d.Name == "s1:lib" && d.ManagedEntry {
			entries = append(entries, d)
		}
	}
	if len(entries) != 2 || entries[0].Version != "1.0" || entries[1].Version != "2.0" {
		t.Fatalf("entries for lib: %+v; want the pom's at 1.0 and the profile's at 2.0 (the fixture moved)", entries)
	}
	if entries[0].Type != model.ScopeTest || entries[1].Type != model.ScopeRuntime {
		t.Errorf("scopes %q and %q; each entry's row has the scope it writes (test, and none)", entries[0].Type, entries[1].Type)
	}
}

// A dependency that is given no managed version is given no managed scope:
// a profile that is on declares the dependency with a version, so another
// profile's declaration of it with no version is withheld
// (profile_managed), and that row keeps the scope it writes. One answer
// decides both: the scope is not asked for again past what withheld the
// version.
func TestAManagedScopeIsNotGivenWhereTheManagedVersionIsWithheld(t *testing.T) {
	on := "<profile><id>a</id><activation><activeByDefault>true</activeByDefault></activation>" +
		edgeDeps(edgeDep("s1", "lib", scopeV+"<scope>compile</scope>")) + "</profile>"
	off := "<profile><id>b</id>" + edgeDeps(edgeDep("s1", "lib", "")) + "</profile>"
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", "<profiles>"+on+off+"</profiles>"),
	})
	var rows []model.LibyearDep
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
		if d.Name == "s1:lib" {
			rows = append(rows, d)
		}
	}
	if len(rows) != 2 || rows[0].Version != "1.0" || rows[1].Version != "" || rows[1].VersionReason != model.VersionReasonProfileManaged {
		t.Fatalf("rows for lib: %+v; want the first profile's at 1.0 and the second's withheld as profile_managed (the fixture moved)", rows)
	}
	if rows[1].Type != model.ScopeRuntime {
		t.Errorf("the withheld declaration has scope %q; no managed entry is given to it", rows[1].Type)
	}
}

// An entry that cannot say at what version, under a dependency that writes
// none: the version is withheld as before (Maven refuses the build:
// "'dependencies.dependency.version' for s1:lib:jar is missing"), and the
// row, which has no version, keeps the scope it writes.
func TestAnEntryWithNoVersionGivesADependencyWithNoneNoScope(t *testing.T) {
	for _, entry := range []string{"<scope>test</scope>", "<version>${nope}</version><scope>test</scope>"} {
		root := writeTree(t, scopeTree(edgeManaged(edgeDep("s1", "lib", entry)), "", "", "", nil))
		row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
		if row.Version != "" || row.VersionReason != model.VersionReasonValueNotRead {
			t.Fatalf("entry %q: version %q (reason %q); want none, value_not_read", entry, row.Version, row.VersionReason)
		}
		if row.Type != model.ScopeRuntime || row.BuiltByTheRepository() {
			t.Errorf("entry %q: scope %q, marked %v; a row with no version keeps the scope it writes and is not marked", entry, row.Type, row.BuiltByTheRepository())
		}
	}
}
