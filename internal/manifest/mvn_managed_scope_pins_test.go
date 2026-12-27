// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// More of the scope a dependencyManagement entry gives: the places where
// the scope is NOT decided, each with a control beside it in which it is.
// Maven's answers are of Maven 3.10.3, `mvn -o -X test-compile`, on macOS
// (a profile activated by <os><family>windows</family></os> is off there).

// scopeWindowsProfile is a profile only a Windows machine activates: its
// state is not known to the reader.
func scopeWindowsProfile(body string) string {
	return "<profiles><profile><id>p</id><activation><os><family>windows</family></os></activation>" + body + "</profile></profiles>"
}

// A pom two builds read, which give its dependency two versions and two
// scopes: the root's command line says -Dv=1.0 -Ds=test and top2's says
// -Dv=2.0 -Ds=provided. Maven started at the root logs "s1:lib:jar:1.0
// [test]" under app, and started in top2 "s1:lib:jar:2.0 [provided]". No
// version is one every build gives, so the row is withheld, and it takes
// neither build's managed scope: it keeps the scope it writes.
func TestARowTheBuildsDisagreeOnTakesNoManagedScope(t *testing.T) {
	top2 := edgeHead + `<groupId>s1</groupId><artifactId>top2</artifactId><version>1.0</version><packaging>pom</packaging>
<modules><module>../lib</module><module>../app</module></modules></project>`
	tree := func(top2Config string) string {
		return writeTree(t, map[string]string{
			"pom.xml": edgeRoot("s1", []string{"lib", "app"}, "<properties><v>1.0</v><s>compile</s></properties>"+
				edgeManaged(edgeDep("s1", "lib", "<version>${v}</version><scope>${s}</scope>"))),
			".mvn/maven.config":      "-Dv=1.0\n-Ds=test\n",
			"lib/pom.xml":            edgeModule("s1", "lib", ""),
			"app/pom.xml":            edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", ""))),
			"top2/pom.xml":           top2,
			"top2/.mvn/maven.config": top2Config,
		})
	}
	// The control: both builds say the same, and the row has their version
	// and their scope.
	if row := scopeDependency(t, tree("-Dv=1.0\n-Ds=test\n"), "app/pom.xml", "s1:lib"); row.Version != "1.0" || row.Type != model.ScopeTest {
		t.Fatalf("both builds at 1.0 and test: version %q, scope %q (the fixture moved)", row.Version, row.Type)
	}
	row := scopeDependency(t, tree("-Dv=2.0\n-Ds=provided\n"), "app/pom.xml", "s1:lib")
	if row.Version != "" || row.VersionReason != model.VersionReasonValueNotRead {
		t.Fatalf("version %q (reason %q); the builds give 1.0 and 2.0, so none is stored", row.Version, row.VersionReason)
	}
	if row.Type != model.ScopeRuntime {
		t.Errorf("scope %q; the builds give test and provided, so the row keeps the scope it writes (runtime)", row.Type)
	}
	if row.BuiltByTheRepository() {
		t.Errorf("marked (ReactorVersion %q) with no version", row.ReactorVersion)
	}
}

// A profile whose state is not known holds an entry for the dependency at
// the same version, its scope written with a value of the building machine
// (an environment variable). It would take the place of the pom's entry,
// so the version is the same either way and the scope is not decided: on
// such a machine the variable may say system. Maven on macOS, the profile
// off: "s1:lib:jar:1.0 [compile]". The row keeps the scope it writes and
// is not taken for a module of the build.
func TestAManagedScopeAProfileOfUnknownStateWritesWithAMachineValueIsNotDecided(t *testing.T) {
	tree := func(profileScope string) string {
		return writeTree(t, map[string]string{
			"pom.xml": edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV))+
				scopeWindowsProfile(edgeManaged(edgeDep("s1", "lib", scopeV+profileScope)))),
			"lib/pom.xml": edgeModule("s1", "lib", ""),
			"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV))),
		})
	}
	// The control: the profile's entry writes no scope either, so the scope
	// is compile whatever the profile's state, and the row is marked.
	if row := scopeDependency(t, tree(""), "app/pom.xml", "s1:lib"); row.Version != "1.0" || row.Type != model.ScopeRuntime || !row.BuiltByTheRepository() {
		t.Fatalf("both entries with no scope: %+v; want 1.0, runtime and marked (the fixture moved)", row)
	}
	row := scopeDependency(t, tree("<scope>${env.AVELOXIS_SCOPE_PROBE}</scope>"), "app/pom.xml", "s1:lib")
	if row.Version != "1.0" || row.VersionReason != "" {
		t.Fatalf("version %q (reason %q); both entries manage it at 1.0", row.Version, row.VersionReason)
	}
	if row.Type != model.ScopeRuntime {
		t.Errorf("scope %q; a scope that is not decided leaves the row as it was", row.Type)
	}
	if row.BuiltByTheRepository() {
		t.Errorf("marked (ReactorVersion %q) though the profile's entry has a scope the building machine sets", row.ReactorVersion)
	}
}

// An import that a profile of unknown state would replace with another
// version of the BOM. One way's BOM manages the dependency with no scope,
// the other's at the same version with a scope the building machine sets.
// Both ways give "no scope known" as a text, and only one of them is
// decided: the scope is not decided. Maven on macOS, the profile off:
// "s1:lib:jar:1.0 [compile]". The row keeps the scope it writes and is not
// taken for a module of the build.
func TestAManagedScopeOneWayOfAnImportDoesNotDecideIsNotDecided(t *testing.T) {
	bom := func(version, scope string) string {
		return edgeHead + `<groupId>s1</groupId><artifactId>bomy</artifactId><version>` + version + `</version>` + edgePom +
			edgeManaged(edgeDep("s1", "lib", scopeV+scope)) + `</project>`
	}
	imp := func(version string) string {
		return edgeDep("s1", "bomy", "<version>"+version+"</version><type>pom</type><scope>import</scope>")
	}
	tree := func(otherScope string) string {
		return writeTree(t, map[string]string{
			"pom.xml":       edgeRoot("s1", []string{"lib", "bomy1", "bomy2", "app"}, ""),
			"lib/pom.xml":   edgeModule("s1", "lib", ""),
			"bomy1/pom.xml": bom("1.0", ""),
			"bomy2/pom.xml": bom("2.0", otherScope),
			"app/pom.xml": edgeModule("s1", "app", edgeManaged(imp("1.0"))+scopeWindowsProfile(edgeManaged(imp("2.0")))+
				edgeDeps(edgeDep("s1", "lib", scopeV))),
		})
	}
	// The control: both BOMs manage it with no scope, and the row is marked.
	if row := scopeDependency(t, tree(""), "app/pom.xml", "s1:lib"); row.Version != "1.0" || row.Type != model.ScopeRuntime || !row.BuiltByTheRepository() {
		t.Fatalf("both ways with no scope: %+v; want 1.0, runtime and marked (the fixture moved)", row)
	}
	row := scopeDependency(t, tree("<scope>${env.AVELOXIS_SCOPE_PROBE}</scope>"), "app/pom.xml", "s1:lib")
	if row.Version != "1.0" || row.VersionReason != "" {
		t.Fatalf("version %q (reason %q); the dependency writes 1.0", row.Version, row.VersionReason)
	}
	if row.Type != model.ScopeRuntime {
		t.Errorf("scope %q; a scope one way does not decide leaves the row as it was", row.Type)
	}
	if row.BuiltByTheRepository() {
		t.Errorf("marked (ReactorVersion %q) though one way's entry has a scope the building machine sets", row.ReactorVersion)
	}
}

// A dependency that writes its version asks for its managing entry for the
// scope alone, and that question changes nothing of any other row: the
// reasons it met on its way (here a BOM import that two poms of the build
// have the coordinates of) are not another row's reason. The dependency
// below it is managed by the pom's own entry, whose version is a property
// nothing sets: its reason is value_not_read, with the first row there or
// not. (Maven refuses this build, two projects having one set of
// coordinates: this is about the reader's reasons alone.)
func TestAQuestionForTheScopeAloneGivesNoOtherRowItsReason(t *testing.T) {
	dup := edgeHead + `<groupId>s1</groupId><artifactId>dup</artifactId><version>1.0</version>` + edgePom + `</project>`
	tree := func(first string) string {
		return writeTree(t, map[string]string{
			"pom.xml":     edgeRoot("s1", []string{"lib", "d1", "d2", "app"}, ""),
			"lib/pom.xml": edgeModule("s1", "lib", ""),
			"d1/pom.xml":  dup,
			"d2/pom.xml":  dup,
			"app/pom.xml": edgeModule("s1", "app", edgeManaged(edgeDep("ext", "b", "<version>${nope}</version>"), edgeDep("s1", "dup", edgeImport))+
				edgeDeps(first, edgeDep("ext", "b", ""))),
		})
	}
	reasonOf := func(root string) string {
		t.Helper()
		row := scopeDependency(t, root, "app/pom.xml", "ext:b")
		if row.Version != "" {
			t.Fatalf("ext:b has the version %q; its entry's version is a property nothing sets (the fixture moved)", row.Version)
		}
		return row.VersionReason
	}
	alone := reasonOf(tree(""))
	if alone != model.VersionReasonValueNotRead {
		t.Fatalf("ext:b alone: reason %q, want value_not_read (the fixture moved)", alone)
	}
	// The row before it writes a version and no scope, and no entry manages
	// it: its question passes the import that is not obtained.
	root := tree(edgeDep("ext", "a", scopeV))
	if a := scopeDependency(t, root, "app/pom.xml", "ext:a"); a.Version != "1.0" || a.VersionReason != "" || a.Type != model.ScopeRuntime {
		t.Errorf("ext:a: %+v; it writes 1.0 and no entry manages it", a)
	}
	if got := reasonOf(root); got != alone {
		t.Errorf("ext:b after a row that asks for its scope alone: reason %q, and %q without that row", got, alone)
	}
	// And the same pom read whole gives the same rows in the same order.
	if d := NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{}); len(d.Deps) != 4 {
		t.Errorf("%d rows, want the two entries and the two dependencies", len(d.Deps))
	}
}

// A dependency that writes its version and writes its scope with a
// property two builds set otherwise: the root's command line says -Ds=test
// and top2's -Ds=provided. Maven started at the root logs "s1:lib:jar:1.0
// [test]" under app, and started in top2 "s1:lib:jar:1.0 [provided]": one
// version, two scopes. The version every build gives is kept; the scope,
// which the builds do not agree on, is not decided, and the row has the
// scope a declaration with no decided scope has (runtime). It is taken for
// a module of the build only when no build reads it from a systemPath.
func TestAWrittenScopeThatBuildsDisagreeOnWithholdsNoVersion(t *testing.T) {
	top2 := edgeHead + `<groupId>s1</groupId><artifactId>top2</artifactId><version>1.0</version><packaging>pom</packaging>
<modules><module>../lib</module><module>../app</module></modules></project>`
	for _, c := range []struct {
		name, here, there, wantType string
		marked                      bool
	}{
		{"test in both builds", "test", "test", model.ScopeTest, true},
		{"test in one build, provided in the other", "test", "provided", model.ScopeRuntime, true},
		{"provided in one build, test in the other", "provided", "test", model.ScopeRuntime, true},
		{"compile in one build, runtime in the other", "compile", "runtime", model.ScopeRuntime, true},
		{"test in one build, system in the other", "test", "system", model.ScopeRuntime, false},
		{"system in one build, test in the other", "system", "test", model.ScopeRuntime, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":           edgeRoot("s1", []string{"lib", "app"}, ""),
				".mvn/maven.config": "-Ds=" + c.here + "\n",
				"lib/pom.xml":       edgeModule("s1", "lib", ""),
				"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib",
					scopeV+"<scope>${s}</scope><systemPath>${project.basedir}/lib.jar</systemPath>"))),
				"top2/pom.xml":           top2,
				"top2/.mvn/maven.config": "-Ds=" + c.there + "\n",
			})
			row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
			if row.Version != "1.0" || row.VersionReason != "" {
				t.Fatalf("version %q (reason %q): the builds' scopes withheld a version every build gives", row.Version, row.VersionReason)
			}
			if row.Requirement != "s1:lib:1.0" {
				t.Errorf("requirement %q, want s1:lib:1.0", row.Requirement)
			}
			if row.Type != c.wantType {
				t.Errorf("scope %q, want %q", row.Type, c.wantType)
			}
			if got := row.BuiltByTheRepository(); got != c.marked {
				t.Errorf("marked = %v (ReactorVersion %q), want %v", got, row.ReactorVersion, c.marked)
			}
			// The literal stages join the builds' readings the same way.
			literalCompare(t, root, []string{"app/pom.xml", "lib/pom.xml", "pom.xml", "top2/pom.xml"}, nil, c.name)
		})
	}
}

// Builds that disagree on the version too still withhold it: here the
// version and the scope are both written with properties the two command
// lines set otherwise (Maven: "s1:lib:jar:1.0 [test]" started at the root,
// "s1:lib:jar:2.0 [provided]" started in top2).
func TestAWrittenScopeAndVersionThatBuildsDisagreeOnWithholdTheVersion(t *testing.T) {
	top2 := edgeHead + `<groupId>s1</groupId><artifactId>top2</artifactId><version>1.0</version><packaging>pom</packaging>
<modules><module>../lib</module><module>../app</module></modules></project>`
	root := writeTree(t, map[string]string{
		"pom.xml":                edgeRoot("s1", []string{"lib", "app"}, ""),
		".mvn/maven.config":      "-Dv=1.0\n-Ds=test\n",
		"lib/pom.xml":            edgeModule("s1", "lib", ""),
		"app/pom.xml":            edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", "<version>${v}</version><scope>${s}</scope>"))),
		"top2/pom.xml":           top2,
		"top2/.mvn/maven.config": "-Dv=2.0\n-Ds=provided\n",
	})
	row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
	if row.Version != "" || row.VersionReason != model.VersionReasonValueNotRead {
		t.Errorf("version %q (reason %q); the builds give 1.0 and 2.0, so none is stored", row.Version, row.VersionReason)
	}
	if row.Type != model.ScopeRuntime || row.BuiltByTheRepository() {
		t.Errorf("scope %q, marked %v; want the scope of a declaration with no decided scope, and no mark", row.Type, row.BuiltByTheRepository())
	}
}

// A row one build has and another does not: the pom's own declaration,
// which a profile that top2's command line turns on (-Dx) declares too.
// Started at the root the declaration stands and its entry gives it test;
// started in top2 the profile's declaration stands in its place (Maven:
// "s1:lib:jar:1.0 [test]" under app in both builds, from the one
// declaration or the other). The builds do not both give the row, so it is
// withheld, and what is left of it is the merged context's, which gives a
// declaration a profile may replace no managed scope: it keeps the scope
// it writes, and neither build's.
func TestARowOneBuildDropsTakesNoBuildsManagedScope(t *testing.T) {
	top2 := edgeHead + `<groupId>s1</groupId><artifactId>top2</artifactId><version>1.0</version><packaging>pom</packaging>
<modules><module>../lib</module><module>../app</module></modules></project>`
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV))+
			"<profiles><profile><id>p</id><activation><property><name>x</name></property></activation>"+
			edgeDeps(edgeDep("s1", "lib", scopeV))+"</profile></profiles>"),
		"top2/pom.xml":           top2,
		"top2/.mvn/maven.config": "-Dx=1\n",
	})
	var rows []model.LibyearDep
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
		if d.Name == "s1:lib" {
			rows = append(rows, d)
		}
	}
	if len(rows) != 2 {
		t.Fatalf("rows for lib: %+v; want the pom's own and the profile's (the fixture moved)", rows)
	}
	own := rows[0]
	if own.Version != "" || own.VersionReason != model.VersionReasonValueNotRead {
		t.Fatalf("the pom's own declaration: version %q (reason %q); want it withheld, one build having it and the other not (the fixture moved)", own.Version, own.VersionReason)
	}
	if own.Type != model.ScopeRuntime {
		t.Errorf("the pom's own declaration has scope %q; a row the builds do not all give keeps the scope it writes", own.Type)
	}
}
