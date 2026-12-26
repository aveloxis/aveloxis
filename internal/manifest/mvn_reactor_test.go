// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.30.4 (summary/43 §20 item 6): a dependency on a module of the declaring
// pom's own build is resolved by Maven from the reactor, never from a
// package repository. The reader marks it (LibyearDep.ReactorVersion) only
// when the dependency's version and the module's coordinates are decided,
// within the same build, on an exact group, artifact and version match, for
// a decided kind the module serves at a scope other than system: the plain
// jar of a module packaged as a jar, or the pom of a module of any packaging,
// a BOM import included (the tests at the end of this file).
// Everything else is not marked. The mark changes no lookup: the analysis
// stores a registry's "not found" for a marked row as built_in_repository.
//
// Maven's own answer, checked with Maven 3.10.3 on 2026-12-20 over these
// shapes (a copy of each in a scratch directory, a local repository of its
// own holding no artifact of the build, `mvn -o compile`):
//   - module b depends on module a at ${project.version} in one reactor:
//     BUILD SUCCESS, a is taken from the reactor (the local repository has
//     no org/example after the build);
//   - the same at version 0.9: "Could not resolve dependencies ...
//     org.example.reactorprobe:a:jar:0.9": Maven asks the repositories;
//   - a and b in two builds of one clone (each its own aggregator): building
//     b's fails the same way for a:1.0-SNAPSHOT: another build's module is
//     not in the reactor.
// This is Maven's ReactorReader (the workspace reader of a build): an
// artifact a project of the reactor has is answered by that project.

const reactorParent = `<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.reactorprobe</groupId>
  <artifactId>parent</artifactId>
  <version>1.0-SNAPSHOT</version>
  <packaging>pom</packaging>
  <modules><module>a</module><module>b</module></modules>
</project>`

const reactorModuleA = `<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <parent><groupId>org.example.reactorprobe</groupId><artifactId>parent</artifactId><version>1.0-SNAPSHOT</version></parent>
  <artifactId>a</artifactId>
  <dependencies>
    <dependency><groupId>junit</groupId><artifactId>junit</artifactId><version>4.13.2</version><scope>test</scope></dependency>
  </dependencies>
</project>`

// reactorModuleB is module b depending on a at the version given.
func reactorModuleB(version string) string {
	return `<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <parent><groupId>org.example.reactorprobe</groupId><artifactId>parent</artifactId><version>1.0-SNAPSHOT</version></parent>
  <artifactId>b</artifactId>
  <dependencies>
    <dependency><groupId>org.example.reactorprobe</groupId><artifactId>a</artifactId><version>` + version + `</version></dependency>
    <dependency><groupId>com.google.guava</groupId><artifactId>guava</artifactId><version>33.0.0-jre</version></dependency>
  </dependencies>
</project>`
}

// reactorRows reads one pom of the clone and returns its rows by name (a
// name declared once in these fixtures).
func reactorRows(t *testing.T, root, rel string) map[string]model.LibyearDep {
	t.Helper()
	d := NewWalk(root, nil).Read(filepath.Join(root, rel), Options{})
	if d.Failure != nil {
		t.Fatalf("%s: %v", rel, d.Failure)
	}
	out := map[string]model.LibyearDep{}
	for _, dep := range d.Deps {
		if _, twice := out[dep.Name]; twice {
			t.Fatalf("%s declares %s twice; the fixture should not", rel, dep.Name)
		}
		out[dep.Name] = dep
	}
	return out
}

// rowOf is the row named, or a failure when there is none: a test whose
// subject moved fails, it does not pass on an absent row.
func rowOf(t *testing.T, rows map[string]model.LibyearDep, name string) model.LibyearDep {
	t.Helper()
	d, ok := rows[name]
	if !ok {
		t.Fatalf("no row for %s; rows: %v", name, rows)
	}
	return d
}

const reactorA = "org.example.reactorprobe:a"

func TestReactorModuleAtTheProjectVersionIsMarked(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("${project.version}"),
	})
	rows := reactorRows(t, root, "b/pom.xml")
	a := rowOf(t, rows, reactorA)
	if a.Version != "1.0-SNAPSHOT" || a.Requirement != reactorA+":1.0-SNAPSHOT" || a.VersionReason != "" {
		t.Fatalf("the row itself changed: %+v", a)
	}
	if a.ReactorVersion != "1.0-SNAPSHOT" || !a.BuiltByTheRepository() {
		t.Errorf("a module of the same reactor at its own version is not marked: ReactorVersion %q", a.ReactorVersion)
	}
	// Only the module: a dependency no pom of the build gives itself is
	// looked up as before.
	if g := rowOf(t, rows, "com.google.guava:guava"); g.ReactorVersion != "" {
		t.Errorf("guava is no module of the build, and was marked %q", g.ReactorVersion)
	}
}

// The version written as it is, with no property: the same answer.
func TestReactorModuleAtALiteralVersionIsMarked(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("1.0-SNAPSHOT"),
	})
	if a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA); a.ReactorVersion != "1.0-SNAPSHOT" {
		t.Errorf("ReactorVersion = %q, want 1.0-SNAPSHOT", a.ReactorVersion)
	}
}

// Another version of the module is not the reactor's: Maven asks the
// repositories for it.
func TestReactorModuleAtAnotherVersionIsLookedUp(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("0.9"),
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	if a.Version != "0.9" {
		t.Fatalf("version %q, want 0.9 (the fixture moved)", a.Version)
	}
	if a.ReactorVersion != "" || a.BuiltByTheRepository() {
		t.Errorf("a:0.9 is not the reactor's a:1.0-SNAPSHOT, and was marked %q", a.ReactorVersion)
	}
}

// A module of ANOTHER build of the same clone is not in this reactor.
func TestModuleOfAnotherBuildIsLookedUp(t *testing.T) {
	one := strings.Replace(reactorParent, "<module>a</module><module>b</module>", "<module>a</module>", 1)
	two := strings.Replace(strings.Replace(reactorParent, "<module>a</module><module>b</module>", "<module>b</module>", 1),
		"<artifactId>parent</artifactId>", "<artifactId>parent2</artifactId>", 1)
	b := strings.Replace(reactorModuleB("1.0-SNAPSHOT"), "<artifactId>parent</artifactId>", "<artifactId>parent2</artifactId>", 1)
	root := writeTree(t, map[string]string{
		"one/pom.xml":   one,
		"one/a/pom.xml": reactorModuleA,
		"two/pom.xml":   two,
		"two/b/pom.xml": b,
	})
	a := rowOf(t, reactorRows(t, root, "two/b/pom.xml"), reactorA)
	if a.Version != "1.0-SNAPSHOT" {
		t.Fatalf("version %q, want 1.0-SNAPSHOT (the fixture moved)", a.Version)
	}
	if a.ReactorVersion != "" {
		t.Errorf("a is a module of another build of the clone, and was marked %q", a.ReactorVersion)
	}
}

// A version the reader does not decide is never matched: it is withheld,
// and looked up (or not) exactly as before.
func TestReactorModuleAtAnUndecidedVersionIsNotMarked(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("${a.version.nothing.sets}"),
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	if a.Version != "" || a.VersionReason == "" {
		t.Fatalf("the undecided version was not withheld (the fixture moved): %+v", a)
	}
	if a.ReactorVersion != "" {
		t.Errorf("an undecided version was marked %q", a.ReactorVersion)
	}
}

// A dependencyManagement entry for a module, at the project's version (the
// common shape of a parent that manages its own modules): Maven resolves any
// use of it from the reactor too.
func TestManagedEntryForAReactorModuleIsMarked(t *testing.T) {
	parent := strings.Replace(reactorParent, "<modules>",
		`<dependencyManagement><dependencies>
      <dependency><groupId>org.example.reactorprobe</groupId><artifactId>a</artifactId><version>${project.version}</version></dependency>
    </dependencies></dependencyManagement>
  <modules>`, 1)
	root := writeTree(t, map[string]string{
		"pom.xml":   parent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("1.0-SNAPSHOT"),
	})
	a := rowOf(t, reactorRows(t, root, "pom.xml"), reactorA)
	if !a.ManagedEntry || a.Version != "1.0-SNAPSHOT" {
		t.Fatalf("the managed entry moved: %+v", a)
	}
	if a.ReactorVersion != "1.0-SNAPSHOT" {
		t.Errorf("the parent's entry for its own module is not marked: %q", a.ReactorVersion)
	}
}

// Two poms of one build with the same coordinates: Maven refuses the build
// ("is duplicated in the reactor"), and no module is matched.
func TestDuplicatedReactorCoordinatesAreNotMatched(t *testing.T) {
	parent := strings.Replace(reactorParent, "<module>a</module><module>b</module>",
		"<module>a</module><module>a2</module><module>b</module>", 1)
	root := writeTree(t, map[string]string{
		"pom.xml":    parent,
		"a/pom.xml":  reactorModuleA,
		"a2/pom.xml": reactorModuleA,
		"b/pom.xml":  reactorModuleB("1.0-SNAPSHOT"),
	})
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "b/pom.xml"), Options{}).Deps {
		if d.ReactorVersion != "" {
			t.Errorf("%s was matched to a module whose coordinates two poms of the build have: %q", d.Name, d.ReactorVersion)
		}
	}
}

// A module whose version rests on a property (CI-friendly ${revision}) is
// matched when the build's command line is the one the module's
// coordinates were worked out in (one .mvn at the build's root, read by
// every build started under it), at the version that command line gives.
func TestReactorModuleOfACIFriendlyVersionWithTheBuildsCommandLine(t *testing.T) {
	ci := func(s string) string {
		return strings.ReplaceAll(s, "<version>1.0-SNAPSHOT</version>", "<version>${revision}</version>")
	}
	root := writeTree(t, map[string]string{
		".mvn/maven.config": "-Drevision=2.0\n",
		"pom.xml":           strings.Replace(ci(reactorParent), "<packaging>", "<properties><revision>1.0-SNAPSHOT</revision></properties><packaging>", 1),
		"a/pom.xml":         ci(reactorModuleA),
		"b/pom.xml":         ci(reactorModuleB("${project.version}")),
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	if a.Version != "2.0" {
		t.Fatalf("version %q, want 2.0 from maven.config (the fixture moved)", a.Version)
	}
	if a.ReactorVersion != "2.0" {
		t.Errorf("ReactorVersion = %q, want 2.0", a.ReactorVersion)
	}
}

// The reader's other rows of the pom are unchanged by the mark: only the new
// field differs from what the same pom gave before it.
func TestReactorMarkChangesNoOtherField(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("${project.version}"),
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	want := model.LibyearDep{Name: reactorA, Version: "1.0-SNAPSHOT", Requirement: reactorA + ":1.0-SNAPSHOT",
		Type: "runtime", Manager: "maven", ReactorVersion: "1.0-SNAPSHOT"}
	a.ManifestPath = ""
	if a.Name != want.Name || a.Version != want.Version || a.Requirement != want.Requirement || a.Type != want.Type ||
		a.Manager != want.Manager || a.VersionSource != "" || len(a.VersionHosts) != 0 || a.NonRegistry ||
		a.ManagedEntry || a.BOMImport || a.ReactorVersion != want.ReactorVersion {
		t.Errorf("row %+v, want %+v", a, want)
	}
}

// The conservative side, on purpose: a module whose version rests on a
// property, in a clone with no .mvn, has its coordinates worked out in its
// own directory's context, which is not the context of the build started
// at the root (the fallback root directory differs). Maven resolves it from
// the reactor; the reader does not claim it, and it is looked up as before
// (docs/architecture/analysis.md).
func TestReactorModuleOfACIFriendlyVersionWithNoCommandLineIsLookedUp(t *testing.T) {
	ci := func(s string) string {
		return strings.ReplaceAll(s, "<version>1.0-SNAPSHOT</version>", "<version>${revision}</version>")
	}
	root := writeTree(t, map[string]string{
		"pom.xml":   strings.Replace(ci(reactorParent), "<packaging>", "<properties><revision>1.0-SNAPSHOT</revision></properties><packaging>", 1),
		"a/pom.xml": ci(reactorModuleA),
		"b/pom.xml": ci(reactorModuleB("${project.version}")),
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	if a.Version != "1.0-SNAPSHOT" {
		t.Fatalf("version %q, want 1.0-SNAPSHOT from the root's properties (the fixture moved)", a.Version)
	}
	if a.ReactorVersion != "" {
		t.Errorf("ReactorVersion = %q; a module whose version rests on a property is matched only in the context it was indexed in", a.ReactorVersion)
	}
}

// Two aggregators of one clone both build b; only one builds a. Started at
// the other, a is not in the reactor, so a dependency of b on a is not the
// reactor's in every build b is read in, and is looked up.
func TestModuleNotBuiltByEveryRootOfThePomIsLookedUp(t *testing.T) {
	second := strings.Replace(strings.Replace(reactorParent, "<module>a</module><module>b</module>", "<module>../b</module>", 1),
		"<artifactId>parent</artifactId>", "<artifactId>only-b</artifactId>", 1)
	root := writeTree(t, map[string]string{
		"pom.xml":        reactorParent,
		"a/pom.xml":      reactorModuleA,
		"b/pom.xml":      reactorModuleB("1.0-SNAPSHOT"),
		"only-b/pom.xml": second,
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	if a.Version != "1.0-SNAPSHOT" {
		t.Fatalf("version %q (the fixture moved)", a.Version)
	}
	if a.ReactorVersion != "" {
		t.Errorf("a is not in the reactor of the build started at only-b, and was marked %q", a.ReactorVersion)
	}
	// Control: without the second aggregator, the same pom is marked.
	root = writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("1.0-SNAPSHOT"),
	})
	if a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA); a.ReactorVersion != "1.0-SNAPSHOT" {
		t.Errorf("control: ReactorVersion = %q, want 1.0-SNAPSHOT", a.ReactorVersion)
	}
}

// A pom that a root builds only through a profile whose state is not known
// may be built without the module beside it: not marked.
func TestPomBuiltOnlyMaybeIsLookedUp(t *testing.T) {
	parent := strings.Replace(reactorParent, "<modules><module>a</module><module>b</module></modules>",
		`<modules><module>a</module></modules>
  <profiles><profile><id>with-b</id><activation><property><name>env.WITH_B</name></property></activation>
    <modules><module>b</module></modules></profile></profiles>`, 1)
	root := writeTree(t, map[string]string{
		"pom.xml":   parent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("1.0-SNAPSHOT"),
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	if a.Version != "1.0-SNAPSHOT" {
		t.Fatalf("version %q (the fixture moved)", a.Version)
	}
	if a.ReactorVersion != "" {
		t.Errorf("b is built from the root only maybe, and its dependency on a was marked %q", a.ReactorVersion)
	}
}

// A root that builds the pom only maybe counts as a build of the pom: when it
// builds the module for sure, the dependency is the reactor's in every build
// (marked); when it does not, the build started there with the profile on
// asks a repository (not marked). The pom's sure root builds the module in
// both.
func TestEveryRootThatMayBuildThePomMustBuildTheModule(t *testing.T) {
	maybeB := `<profiles><profile><id>with-b</id><activation><property><name>env.WITH_B</name></property></activation>
    <modules><module>../b</module></modules></profile></profiles>`
	other := func(modules string) string {
		return strings.Replace(strings.Replace(reactorParent, "<modules><module>a</module><module>b</module></modules>", modules+maybeB, 1),
			"<artifactId>parent</artifactId>", "<artifactId>other</artifactId>", 1)
	}
	for _, c := range []struct {
		name, modules, want string
	}{
		{"the maybe root builds the module", "<modules><module>../a</module></modules>", "1.0-SNAPSHOT"},
		{"the maybe root does not build the module", "", ""},
	} {
		root := writeTree(t, map[string]string{
			"pom.xml":       reactorParent,
			"a/pom.xml":     reactorModuleA,
			"b/pom.xml":     reactorModuleB("1.0-SNAPSHOT"),
			"other/pom.xml": other(c.modules),
		})
		a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
		if a.Version != "1.0-SNAPSHOT" {
			t.Fatalf("%s: version %q (the fixture moved)", c.name, a.Version)
		}
		if a.ReactorVersion != c.want {
			t.Errorf("%s: ReactorVersion = %q, want %q", c.name, a.ReactorVersion, c.want)
		}
	}
}

// A pom that depends on its own coordinates: Maven refuses the build (a
// cycle in the reactor), and the row is not marked.
func TestPomThatDependsOnItselfIsNotMarked(t *testing.T) {
	self := strings.Replace(reactorModuleB("1.0-SNAPSHOT"), "<artifactId>a</artifactId>", "<artifactId>b</artifactId>", 1)
	root := writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": self,
	})
	b := rowOf(t, reactorRows(t, root, "b/pom.xml"), "org.example.reactorprobe:b")
	if b.Version != "1.0-SNAPSHOT" {
		t.Fatalf("version %q (the fixture moved)", b.Version)
	}
	if b.ReactorVersion != "" {
		t.Errorf("a pom's dependency on itself was marked %q", b.ReactorVersion)
	}
}

// A pom past indexRoots' bound has only some of its roots recorded, so "each
// of its roots builds the module" cannot be read from them. Here every top
// r0000 to r1024 builds m, and all but r1024 build a: the build started at
// r1024 builds m without a, and Maven asks a repository for a there. m is
// past the bound (mvnRootContexts + 1 tops), and the roots it has recorded
// are exactly the tops that build a; the row is not marked.
func TestPomPastTheRootBoundIsNotMarked(t *testing.T) {
	files := map[string]string{
		"m/pom.xml": `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>m</artifactId><version>1</version>` +
			`<dependencies><dependency><groupId>t</groupId><artifactId>a</artifactId><version>1</version></dependency></dependencies></project>`,
		"a/pom.xml": `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>a</artifactId><version>1</version></project>`,
	}
	for i := 0; i <= mvnRootContexts; i++ {
		s := fmt.Sprintf("r%04d", i)
		modules := "<module>../m</module><module>../a</module>"
		if i == mvnRootContexts {
			modules = "<module>../m</module>"
		}
		files[s+"/pom.xml"] = `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>` + s +
			`</artifactId><version>1</version><packaging>pom</packaging><modules>` + modules + `</modules></project>`
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	m := filepath.Join(root, "m", "pom.xml")
	var a *model.LibyearDep
	for _, d := range w.Read(m, Options{}).Deps {
		if d.Name == "t:a" {
			a = &d
		}
	}
	if a == nil || a.Version != "1" {
		t.Fatalf("m's row for t:a: %+v (the fixture moved)", a)
	}
	if !w.pom.rootsPast[m] || w.pom.rootsPast[filepath.Join(root, "a", "pom.xml")] {
		t.Fatalf("m past the bound %t, a past the bound %t; want m only (the fixture moved)",
			w.pom.rootsPast[m], w.pom.rootsPast[filepath.Join(root, "a", "pom.xml")])
	}
	if a.ReactorVersion != "" {
		t.Errorf("a pom past the root bound had its dependency on a marked %q; the build started at r%04d has no a", a.ReactorVersion, mvnRootContexts)
	}
}

// A maven.config that narrows the reactor (-pl/--projects, -rf/--resume-from,
// -N/--non-recursive) builds fewer modules than the root lists: with
// `-pl b`, Maven 3.10.3 started at the root builds b alone and asks a
// repository for a ("Could not find artifact ...a:jar:1.0-SNAPSHOT"). Which
// modules such a build holds is not modelled, so a root whose command line
// narrows the reactor marks nothing (an honest unknown). -am adds modules and
// narrows nothing.
func TestARootWhoseCommandLineNarrowsTheReactorMarksNothing(t *testing.T) {
	for _, c := range []struct {
		name, config, want string
	}{
		{"-pl on its own line", "-pl\nb\n", ""},
		{"--projects=", "--projects=b\n", ""},
		{"-rf", "-rf\nb\n", ""},
		{"--resume-from=", "--resume-from=:b\n", ""},
		{"-N", "-N\n", ""},
		{"--non-recursive", "--non-recursive\n", ""},
		{"-am narrows nothing", "-am\n", "1.0-SNAPSHOT"},
		{"no option that narrows", "-B\n", "1.0-SNAPSHOT"},
	} {
		root := writeTree(t, map[string]string{
			".mvn/maven.config": c.config,
			"pom.xml":           reactorParent,
			"a/pom.xml":         reactorModuleA,
			"b/pom.xml":         reactorModuleB("1.0-SNAPSHOT"),
		})
		a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
		if a.Version != "1.0-SNAPSHOT" {
			t.Fatalf("%s: version %q (the fixture moved)", c.name, a.Version)
		}
		if a.ReactorVersion != c.want {
			t.Errorf("%s: ReactorVersion = %q, want %q", c.name, a.ReactorVersion, c.want)
		}
	}
}

// A root whose command line is not read (an option this reader does not
// model) has a reactor that is not known either: nothing is marked.
func TestARootWhoseCommandLineIsNotReadMarksNothing(t *testing.T) {
	root := writeTree(t, map[string]string{
		".mvn/maven.config": "--an-option-maven-does-not-have\n",
		"pom.xml":           reactorParent,
		"a/pom.xml":         reactorModuleA,
		"b/pom.xml":         reactorModuleB("1.0-SNAPSHOT"),
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	if a.Version != "1.0-SNAPSHOT" {
		t.Fatalf("version %q (the fixture moved)", a.Version)
	}
	if a.ReactorVersion != "" {
		t.Errorf("a root whose command line is not read marked %q", a.ReactorVersion)
	}
}

// A maven.config that names a pom with -f/--file starts the build at that
// pom, whatever the root's <modules> list: Maven 3.10.3 started at the root
// with `-f a/pom.xml` builds a alone, and started in b/ it reads b/a/pom.xml
// ("Non-readable POM"). Which reactor such a build holds is not modelled, so
// a root whose command line names a file marks nothing (an honest unknown).
func TestARootWhoseCommandLineNamesAFileMarksNothing(t *testing.T) {
	for _, c := range []struct{ name, config string }{
		{"-f naming a module", "-f\na/pom.xml\n"},
		{"-f naming the root pom", "-f\npom.xml\n"},
		{"--file=", "--file=pom.xml\n"},
	} {
		root := writeTree(t, map[string]string{
			".mvn/maven.config": c.config,
			"pom.xml":           reactorParent,
			"a/pom.xml":         reactorModuleA,
			"b/pom.xml":         reactorModuleB("1.0-SNAPSHOT"),
		})
		a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
		if a.Version != "1.0-SNAPSHOT" {
			t.Fatalf("%s: version %q (the fixture moved)", c.name, a.Version)
		}
		if a.ReactorVersion != "" {
			t.Errorf("%s: a root whose command line names a file marked %q", c.name, a.ReactorVersion)
		}
	}
}

// The kind of artifact asked for (Copilot's review of PR #273, r5003071500).
// Maven's reactor answers a dependency with what the module produces: the
// plain jar of a jar module, and the pom of any module. Maven 3.10.3
// offline, 2026-12-21, a reactor of
// a jar module, a pom module and one consumer per case, a local repository
// of its own holding no artifact of the build (the plain jar, test-jar and
// classifier cases at compile, package and verify; the pom cases at compile
// and package, a war module's at compile only, the war plugin not being in
// the local repository):
//   - a plain jar (no <type>, <type>jar</type>, or <type>${k}</type> with k
//     set to jar) on a jar module: resolved at every phase;
//   - a plain jar on a module whose packaging is pom: "Could not resolve
//     dependencies" at every phase;
//   - <type>test-jar</type> on a jar module that builds none: the same;
//   - <classifier>extra</classifier> on a jar module: resolved at compile
//     (the module's classes), not at package or verify;
//   - <type>pom</type> on a jar, a pom or a war module (and on a packaging
//     written as a property), at scope compile, test, provided, runtime or
//     import, and a BOM import of any of them: resolved (the module's pom);
//     with a classifier, or written POM, or at scope system: "Could not
//     resolve dependencies".
// The first and the resolved pom requests are marked: every other kind keeps
// what 0.30.3 stored for a registry's "not found" (not_on_registry), the
// answer that cannot be wrong about the build.

// reactorModuleBDeclaring is module b with one dependency on a, the given
// XML inside the dependency element and inside <properties>.
func reactorModuleBDeclaring(inDependency, props string) string {
	return `<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <parent><groupId>org.example.reactorprobe</groupId><artifactId>parent</artifactId><version>1.0-SNAPSHOT</version></parent>
  <artifactId>b</artifactId>
  <properties>` + props + `</properties>
  <dependencies>
    <dependency><groupId>org.example.reactorprobe</groupId><artifactId>a</artifactId><version>${project.version}</version>` + inDependency + `</dependency>
  </dependencies>
</project>`
}

// reactorModuleAPackaged is module a with the given packaging element.
func reactorModuleAPackaged(packaging string) string {
	return `<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <parent><groupId>org.example.reactorprobe</groupId><artifactId>parent</artifactId><version>1.0-SNAPSHOT</version></parent>
  <artifactId>a</artifactId>` + packaging + `
  <properties><pk>jar</pk></properties>
</project>`
}

// The kinds the reactor serves, case by case from Maven 3.10.3 (offline, a
// private local repository holding none of the build's own artifacts,
// 2026-12-21): the plain jar from a module packaged as a jar, and the pom
// from a module of any packaging (jar, pom, war, a packaging written as a
// property), with no classifier, at any scope but system. "POM" is not
// "pom" to Maven, and a classifier on a pom request fails ("Path
// g/lib/1.0/lib-1.0-x.pom NOT allowed").
func TestReactorMarkNeedsAKindTheReactorServes(t *testing.T) {
	for _, c := range []struct {
		name, inDependency, props, packaging string
		marked                               bool
	}{
		{"no type, a module with no packaging", "", "", "", true},
		{"type jar, packaging jar", "<type>jar</type>", "", "<packaging>jar</packaging>", true},
		{"a type that is a property set to jar", "<type>${k}</type>", "<k>jar</k>", "", true},
		{"no type, a pom module", "", "", "<packaging>pom</packaging>", false},
		{"no type, a war module", "", "", "<packaging>war</packaging>", false},
		{"no type, a packaging written as a property", "", "", "<packaging>${pk}</packaging>", false},
		{"type test-jar", "<type>test-jar</type>", "", "", false},
		{"a classifier", "<classifier>extra</classifier>", "", "", false},
		{"type pom, a module with no packaging", "<type>pom</type>", "", "", true},
		{"type pom, a pom module", "<type>pom</type>", "", "<packaging>pom</packaging>", true},
		{"type pom, a war module", "<type>pom</type>", "", "<packaging>war</packaging>", true},
		{"type pom, a packaging written as a property", "<type>pom</type>", "", "<packaging>${pk}</packaging>", true},
		{"type pom written with spaces", "<type> pom </type>", "", "", true},
		{"a type that is a property set to pom", "<type>${k}</type>", "<k>pom</k>", "<packaging>pom</packaging>", true},
		{"type pom, scope test", "<type>pom</type><scope>test</scope>", "", "", true},
		{"type pom, scope runtime", "<type>pom</type><scope>runtime</scope>", "", "<packaging>pom</packaging>", true},
		{"type pom, scope import outside dependencyManagement", "<type>pom</type><scope>import</scope>", "", "<packaging>pom</packaging>", true},
		{"type pom with a classifier", "<type>pom</type><classifier>x</classifier>", "", "", false},
		{"type pom with a classifier, a pom module", "<type>pom</type><classifier>x</classifier>", "", "<packaging>pom</packaging>", false},
		{"type POM in capitals", "<type>POM</type>", "", "", false},
		{"type pom, scope system", "<type>pom</type><scope>system</scope><systemPath>${project.basedir}/a.pom</systemPath>", "", "", false},
		{"a type that is a property not set", "<type>${unset}</type>", "", "", false},
		{"a classifier that is a property not set", "<classifier>${unset}</classifier>", "", "", false},
		// Maven reads a system dependency from its systemPath, never from
		// the reactor: "Could not resolve dependencies ... (system)" (Maven
		// 3.10.3, round 1 of the review, F2-4).
		{"scope system", "<scope>system</scope><systemPath>${project.basedir}/a.jar</systemPath>", "", "", false},
		{"a scope that is a property set to system", "<scope>${s}</scope><systemPath>${project.basedir}/a.jar</systemPath>", "<s>system</s>", "", false},
		{"a scope that is a property not set", "<scope>${unset}</scope>", "", "", false},
		{"scope test", "<scope>test</scope>", "", "", true},
		{"a scope that is a property set to provided", "<scope>${s}</scope>", "<s>provided</s>", "", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":   reactorParent,
				"a/pom.xml": reactorModuleAPackaged(c.packaging),
				"b/pom.xml": reactorModuleBDeclaring(c.inDependency, c.props),
			})
			a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
			if a.Version != "1.0-SNAPSHOT" {
				// The premise: the version is decided, so only the kind
				// can keep the row unmarked.
				t.Fatalf("the row's version is %q (reason %q); the case needs it decided", a.Version, a.VersionReason)
			}
			if got := a.BuiltByTheRepository(); got != c.marked {
				t.Errorf("marked = %v (ReactorVersion %q), want %v", got, a.ReactorVersion, c.marked)
			}
		})
	}
}

// A BOM imported from a module of the same build is taken from the reactor,
// whatever the module's packaging (Maven 3.10.3, 2026-12-21: an import of a
// jar, a pom and a war module each builds with a local repository holding
// none of the build's own artifacts). The import is a row of its own
// (BOMImport), and it is marked.
func TestBOMImportOfAModuleOfTheBuildIsMarked(t *testing.T) {
	for _, c := range []struct {
		name, packaging, kind string
		marked                bool
	}{
		{"a jar module", "", "<type>pom</type>", true},
		{"a pom module", "<packaging>pom</packaging>", "<type>pom</type>", true},
		{"a war module", "<packaging>war</packaging>", "<type>pom</type>", true},
		{"a pom module, the type a property set to pom", "<packaging>pom</packaging>", "<type>${bt}</type>", true},
		{"a module packaged as a property", "<packaging>${pk}</packaging>", "<type>pom</type>", true},
		// The same kind rule as a dependency's: an import with a classifier
		// is a build Maven refuses ("imported POM cannot have a classifier").
		{"a pom module, with a classifier", "<packaging>pom</packaging>", "<type>pom</type><classifier>x</classifier>", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			b := `<project xmlns="http://maven.apache.org/POM/4.0.0">
  <modelVersion>4.0.0</modelVersion>
  <parent><groupId>org.example.reactorprobe</groupId><artifactId>parent</artifactId><version>1.0-SNAPSHOT</version></parent>
  <artifactId>b</artifactId>
  <properties><bt>pom</bt></properties>
  <dependencyManagement><dependencies>
    <dependency><groupId>org.example.reactorprobe</groupId><artifactId>a</artifactId><version>${project.version}</version>` + c.kind + `<scope>import</scope></dependency>
  </dependencies></dependencyManagement>
</project>`
			root := writeTree(t, map[string]string{
				"pom.xml":   reactorParent,
				"a/pom.xml": reactorModuleAPackaged(c.packaging),
				"b/pom.xml": b,
			})
			a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
			if !a.BOMImport || a.Version != "1.0-SNAPSHOT" {
				t.Fatalf("the row is BOMImport=%v at %q (reason %q); the case needs a decided import", a.BOMImport, a.Version, a.VersionReason)
			}
			if got := a.BuiltByTheRepository(); got != c.marked {
				t.Errorf("marked = %v (ReactorVersion %q), want %v", got, a.ReactorVersion, c.marked)
			}
		})
	}
}

// A pom two builds read, whose <type> each build values for itself: the row
// is marked only when each build's request is one the module serves (a, a
// module packaged as a jar, serves its jar and its pom; a test-jar it does
// not build, no). The kind decides no field of the row, so the two readings
// still give one row and its version is kept, as before the kind was read.
func TestReactorMarkNeedsAServedKindInEveryBuildOfThePom(t *testing.T) {
	other := strings.Replace(strings.Replace(reactorParent, "<modules><module>a</module><module>b</module></modules>",
		"<modules><module>../a</module><module>../b</module></modules>", 1),
		"<artifactId>parent</artifactId>", "<artifactId>other</artifactId>", 1)
	for _, c := range []struct {
		name, here, there, props string
		marked                   bool
	}{
		{"jar in both builds", "-Dk=jar\n", "-Dk=jar\n", "", true},
		{"jar in one build, test-jar in the other", "-Dk=jar\n", "-Dk=test-jar\n", "", false},
		{"test-jar in one build, jar in the other", "-Dk=test-jar\n", "-Dk=jar\n", "", false},
		{"pom in both builds", "-Dk=pom\n", "-Dk=pom\n", "", true},
		// Each build alone takes a from the reactor: the jar of a module
		// packaged as a jar in one, its pom in the other.
		{"jar in one build, pom in the other", "-Dk=jar\n", "-Dk=pom\n", "", true},
		{"pom in one build, jar in the other", "-Dk=pom\n", "-Dk=jar\n", "", true},
		{"pom in one build, test-jar in the other", "-Dk=pom\n", "-Dk=test-jar\n", "", false},
		{"test-jar in one build, pom in the other", "-Dk=test-jar\n", "-Dk=pom\n", "", false},
		// Both builds read k as jar (the root's -Dk, the other's b's own
		// property); the merged context of the two, which is no build Maven
		// runs, cannot value it. Maven 3.10.3 builds b from either root
		// with a from the reactor (round 1 of the review, F2-1).
		{"jar in both builds, unknown to the merged context", "-Dk=jar\n", "-Dx=1\n", "<k>jar</k>", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":                 reactorParent,
				".mvn/maven.config":       c.here,
				"a/pom.xml":               reactorModuleA,
				"b/pom.xml":               reactorModuleBDeclaring("<type>${k}</type>", c.props),
				"other/pom.xml":           other,
				"other/.mvn/maven.config": c.there,
			})
			a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
			if a.Version != "1.0-SNAPSHOT" {
				t.Fatalf("version %q (reason %q): the readings' kinds withheld the version", a.Version, a.VersionReason)
			}
			if got := a.BuiltByTheRepository(); got != c.marked {
				t.Errorf("marked = %v (ReactorVersion %q), want %v", got, a.ReactorVersion, c.marked)
			}
		})
	}
}

// The literal stages, the tests' second reading of a pom, fold a pom read by
// two builds as the staged reader does: the kind of artifact a row asks for
// decides no field of the row, so it withholds no version there either
// (round 1 of the review, F2-3).
func TestTheLiteralStagesFoldTheKindAsTheStagedReaderDoes(t *testing.T) {
	other := strings.Replace(strings.Replace(reactorParent, "<modules><module>a</module><module>b</module></modules>",
		"<modules><module>../a</module><module>../b</module></modules>", 1),
		"<artifactId>parent</artifactId>", "<artifactId>other</artifactId>", 1)
	root := writeTree(t, map[string]string{
		"pom.xml":                 reactorParent,
		".mvn/maven.config":       "-Dk=jar\n",
		"a/pom.xml":               reactorModuleA,
		"b/pom.xml":               reactorModuleBDeclaring("<type>${k}</type>", ""),
		"other/pom.xml":           other,
		"other/.mvn/maven.config": "-Dk=test-jar\n",
	})
	if rows := literalCompare(t, root, []string{"b/pom.xml"}, nil, "a pom two builds read with two kinds"); rows == 0 {
		t.Fatal("no rows compared: the fixture moved")
	}
}

// A <type> that a profile whose state is not known may change is not decided,
// though the pom's own value of it is jar: the row is not marked (round 2 of
// the review; the kind's reason, not its text, decides here).
func TestReactorMarkNeedsADecidedKind(t *testing.T) {
	maybe := `<profiles><profile><id>p</id><activation><property><name>env.MAYBE</name></property></activation>
    <properties><k>test-jar</k></properties></profile></profiles>`
	b := strings.Replace(reactorModuleBDeclaring("<type>${k}</type>", "<k>jar</k>"), "</project>", maybe+"\n</project>", 1)
	root := writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": b,
	})
	a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
	if a.Version != "1.0-SNAPSHOT" {
		t.Fatalf("the row's version is %q (reason %q); the case needs it decided", a.Version, a.VersionReason)
	}
	if a.BuiltByTheRepository() {
		t.Errorf("a kind a profile of unknown state may change is taken for a plain jar: ReactorVersion %q", a.ReactorVersion)
	}
}

// markReactorModules marks nothing when the kinds it is given do not cover the
// rows (readStaged gives one per row; a caller that does not is refused, not
// indexed past its end).
func TestReactorMarkWithKindsThatDoNotCoverTheRowsMarksNothing(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("${project.version}"),
	})
	path := filepath.Join(root, "b", "pom.xml")
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	w := NewWalk(root, nil)
	deps, asks := w.pom.readStaged(path, string(content))
	if len(deps) < 2 || len(asks) != len(deps) {
		t.Fatalf("readStaged gave %d rows and %d kinds; the fixture needs two rows, one kind each", len(deps), len(asks))
	}
	if marked := w.pom.markReactorModules(path, append([]model.LibyearDep(nil), deps...), asks); !marked[0].BuiltByTheRepository() && !marked[1].BuiltByTheRepository() {
		t.Fatal("with a kind per row nothing is marked: the fixture moved")
	}
	for _, kinds := range [][]mvnReactorAsk{nil, asks[:len(asks)-1]} {
		for _, d := range w.pom.markReactorModules(path, append([]model.LibyearDep(nil), deps...), kinds) {
			if d.ReactorVersion != "" {
				t.Errorf("%d kinds for %d rows marked %s", len(kinds), len(deps), d.Name)
			}
		}
	}
}

// The fold joins what each reading asks the reactor for (mvnReactorAsk) on a
// row every reading gives: it is served only when every reading's request
// is. A row the readings do not all give (a reading that cannot name it
// included) is never marked: it leaves the fold with no version, whatever it
// asks for.
func TestTheFoldServesARowOnlyWhenEveryReadingIs(t *testing.T) {
	row := func(ask mvnReactorAsk, version string) stagedRow {
		r := stagedRow{ask: ask}
		r.dep.Name, r.dep.Version, r.dep.Requirement = "g:m", version, "g:m:"+version
		return r
	}
	jarModule := &pomModel{fields: map[string]string{}}
	pomModule := &pomModel{fields: map[string]string{"packaging": "pom"}}
	for _, c := range []struct {
		name               string
		merged             stagedRow
		readings           []stagedRow
		byJar, byPomModule bool
	}{
		{"jar in every reading", row(mvnAskJar, "1"), []stagedRow{row(mvnAskJar, "1"), row(mvnAskJar, "1")}, true, false},
		{"pom in every reading", row(mvnAskOther, "1"), []stagedRow{row(mvnAskPom, "1"), row(mvnAskPom, "1")}, true, true},
		{"jar in one reading, pom in the other", row(mvnAskJar, "1"), []stagedRow{row(mvnAskJar, "1"), row(mvnAskPom, "1")}, true, false},
		{"pom in one reading, jar in the other", row(mvnAskPom, "1"), []stagedRow{row(mvnAskPom, "1"), row(mvnAskJar, "1")}, true, false},
		{"another kind in one reading", row(mvnAskPom, "1"), []stagedRow{row(mvnAskPom, "1"), row(mvnAskOther, "1")}, false, false},
		{"another kind in the first reading", row(mvnAskPom, "1"), []stagedRow{row(mvnAskOther, "1"), row(mvnAskPom, "1")}, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			var each [][]stagedRow
			for _, r := range c.readings {
				each = append(each, []stagedRow{r})
			}
			got := mvnRowsOfRoots([]stagedRow{c.merged}, each)[0]
			if got.dep.Version != "1" {
				t.Fatalf("the readings agree on version 1; the fold gave %q", got.dep.Version)
			}
			if served := got.ask.servedBy(jarModule); served != c.byJar {
				t.Errorf("request %b served by a jar module = %v, want %v", got.ask, served, c.byJar)
			}
			if served := got.ask.servedBy(pomModule); served != c.byPomModule {
				t.Errorf("request %b served by a pom module = %v, want %v", got.ask, served, c.byPomModule)
			}
		})
	}
	// Rows the readings do not all give, each asking for the pom where it is
	// named: no version leaves the fold, which is what keeps them unmarked
	// (byCoordinates refuses an empty version).
	unnamed := stagedRow{none: true}
	for _, c := range []struct {
		name     string
		merged   stagedRow
		readings [][]stagedRow
	}{
		{"versions 1 and 2, merged 1", row(mvnAskPom, "1"), [][]stagedRow{{row(mvnAskPom, "1")}, {row(mvnAskPom, "2")}}},
		{"versions 1 and 2, merged none", row(mvnAskPom, ""), [][]stagedRow{{row(mvnAskPom, "1")}, {row(mvnAskPom, "2")}}},
		{"named in one reading, not in the other", row(mvnAskPom, "1"), [][]stagedRow{{row(mvnAskPom, "1")}, {unnamed}}},
		{"not named in the first reading", row(mvnAskPom, "1"), [][]stagedRow{{unnamed}, {row(mvnAskPom, "1")}}},
	} {
		if got := mvnRowsOfRoots([]stagedRow{c.merged}, c.readings)[0]; got.dep.Version != "" {
			t.Errorf("%s: the fold gave version %q; a row the readings do not all give must have none", c.name, got.dep.Version)
		}
	}
	// No request at all is never served (the zero value), from any module.
	for _, m := range []*pomModel{jarModule, pomModule} {
		if mvnReactorAsk(0).servedBy(m) {
			t.Errorf("no request is served by a module with fields %v", m.fields)
		}
	}
}

// Each build of a pom must take the row from the reactor: a build that reads
// the dependency from its systemPath, or one whose kind is not decided, keeps
// a row two builds give alike unmarked (round 4 of the review, R4-1). The
// fold joins the readings' requests by OR, so this rests on every named row
// carrying a request that is not zero; the next test pins that directly.
func TestReactorMarkNeedsEveryBuildToBeServed(t *testing.T) {
	other := strings.Replace(strings.Replace(reactorParent, "<modules><module>a</module><module>b</module></modules>",
		"<modules><module>../a</module><module>../b</module></modules>", 1),
		"<artifactId>parent</artifactId>", "<artifactId>other</artifactId>", 1)
	for _, c := range []struct{ name, dep, props, here, there string }{
		{"compile in one build, system in the other", "<scope>${s}</scope><systemPath>${project.basedir}/a.jar</systemPath>", "", "-Ds=compile\n", "-Ds=system\n"},
		{"system in one build, compile in the other", "<scope>${s}</scope><systemPath>${project.basedir}/a.jar</systemPath>", "", "-Ds=system\n", "-Ds=compile\n"},
		// A value of the building machine's environment is not known to the
		// reader (it never reads the process's environment), so that build's
		// kind is not decided.
		{"pom decided in one build, not in the other", "<type>${k}</type>", "<k>pom</k>", "", "-Dk=${env.AVELOXIS_REACTOR_PROBE_KIND}\n"},
		{"pom not decided in one build, decided in the other", "<type>${k}</type>", "<k>pom</k>", "-Dk=${env.AVELOXIS_REACTOR_PROBE_KIND}\n", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":                 reactorParent,
				"a/pom.xml":               reactorModuleA,
				"b/pom.xml":               reactorModuleBDeclaring(c.dep, c.props),
				".mvn/maven.config":       c.here,
				"other/pom.xml":           other,
				"other/.mvn/maven.config": c.there,
			})
			a := rowOf(t, reactorRows(t, root, "b/pom.xml"), reactorA)
			if a.Version != "1.0-SNAPSHOT" {
				t.Fatalf("version %q (reason %q): the case needs the two builds to give the row alike", a.Version, a.VersionReason)
			}
			if a.BuiltByTheRepository() {
				t.Errorf("marked (ReactorVersion %q): one build does not take a from the reactor", a.ReactorVersion)
			}
		})
	}
}

// mvnAskOf gives every row a request that is not zero: the fold's OR would
// let a zero be outweighed by another reading's served request.
func TestEveryRequestIsNotZero(t *testing.T) {
	for _, kind := range []pomDepKind{{}, {typ: "pom"}, {typ: "test-jar"}, {classifier: "x"}, {typ: "pom", classifier: "x"}, {typ: "POM"}} {
		for _, kindDecided := range []bool{true, false} {
			for _, scopeDecided := range []bool{true, false} {
				for _, scope := range []string{"", "compile", "test", "import", "system", " system "} {
					if got := mvnAskOf(kind, kindDecided, scopeDecided, scope); got == 0 {
						t.Errorf("mvnAskOf(%+v, %v, %v, %q) = 0", kind, kindDecided, scopeDecided, scope)
					}
				}
			}
		}
	}
}
