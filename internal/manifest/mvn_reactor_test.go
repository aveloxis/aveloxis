// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.30.4 (summary/43 §20 item 6): a dependency on a module of the declaring
// pom's own build is resolved by Maven from the reactor, never from a
// package repository. The reader marks it (LibyearDep.ReactorVersion) only
// when the dependency's version and the module's coordinates are decided,
// within the same build, and on an exact group, artifact and version match.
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
