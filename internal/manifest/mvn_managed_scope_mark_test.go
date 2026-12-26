// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The reactor mark where the managed scope is not given to the row: an
// entry of a pom that was read manages the dependency, and what it gives is
// not known, or the row is one a profile's declaration may stand in the
// place of. The row keeps the scope it writes; whether Maven takes it from
// the reactor is not decided, or is decided by a scope the row does not
// show. Maven's answers are of Maven 3.10.3 (`mvn -o -X test-compile`) on
// macOS, where a profile activated by <os><family>mac</family></os> is on
// and one for windows is off.

const markSystem = "<scope>system</scope><systemPath>${project.basedir}/nosuch.jar</systemPath>"

func markOSProfile(family, body string) string {
	return "<profiles><profile><id>p</id><activation><os><family>" + family + "</family></os></activation>" + body + "</profile></profiles>"
}

// The only entry for the dependency is in a profile the building machine
// activates: with the profile on Maven gives the entry's scope ("[system]",
// "[test]"), with it off "[compile]". The reader does not know the
// profile's state, so the scope is not decided: the row keeps the scope it
// writes, and is not taken for a module of the build, whatever scope the
// profile's entry writes.
func TestAnEntryOnlyAProfileOfUnknownStateHoldsDecidesNoMark(t *testing.T) {
	for _, c := range []struct{ name, family, scope, maven string }{
		{"system, the profile on", "mac", markSystem, "[system]"},
		{"system, the profile off", "windows", markSystem, "[compile]"},
		{"test, the profile on", "mac", "<scope>test</scope>", "[test]"},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, markOSProfile(c.family, edgeManaged(edgeDep("s1", "lib", scopeV+c.scope)))),
				"lib/pom.xml": edgeModule("s1", "lib", ""),
				"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV))),
			})
			row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
			if row.Version != "1.0" || row.VersionReason != "" {
				t.Fatalf("version %q (reason %q); the dependency writes 1.0", row.Version, row.VersionReason)
			}
			if row.Type != model.ScopeRuntime {
				t.Errorf("scope %q; an entry that may not be there gives the row no scope (Maven: %s)", row.Type, c.maven)
			}
			if row.BuiltByTheRepository() {
				t.Errorf("marked (ReactorVersion %q) though the scope the entry gives is not decided (Maven: %s)", row.ReactorVersion, c.maven)
			}
		})
	}
	// The control: no profile, no entry, and the row is marked.
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, ""),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV))),
	})
	if row := scopeDependency(t, root, "app/pom.xml", "s1:lib"); !row.BuiltByTheRepository() {
		t.Errorf("the control, with no entry at all, is not marked: %+v", row)
	}
}

// The same past the bound of build contexts: 33 aggregators build app, one
// of them with -Pp, whose profile manages lib at system. Maven started in
// that one gives "[system]", in every other "[compile]". The pom is read
// once, in a context merged from theirs, where the profile's state is not
// known.
func TestPastTheContextBoundAnEntryOneBuildsProfileHoldsDecidesNoMark(t *testing.T) {
	profile := "<profiles><profile><id>p</id>" + edgeManaged(edgeDep("s1", "lib", scopeV+markSystem)) + "</profile></profiles>"
	files := map[string]string{
		"pom.xml":     edgeRoot("s1", nil, profile),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", scopeV))),
	}
	for i := 0; i <= mvnImportContexts; i++ {
		dir := fmt.Sprintf("top%03d", i)
		files[dir+"/pom.xml"] = edgeHead + `<groupId>s1</groupId><artifactId>` + dir + `</artifactId><version>1.0</version>` + edgePom +
			`<modules><module>../lib</module><module>../app</module></modules></project>`
		config := fmt.Sprintf("-Dn=%d\n", i)
		if i == 1 {
			config = "-Pp\n" + config
		}
		files[dir+"/.mvn/maven.config"] = config
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	var row *model.LibyearDep
	for _, d := range w.Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
		if d.Name == "s1:lib" {
			row = &d
		}
	}
	if row == nil || row.Version != "1.0" {
		t.Fatalf("app's row for lib is %+v (the fixture moved)", row)
	}
	if w.pom.readsByRoot() {
		t.Fatalf("%d aggregators are read by root: the bound moved, and this is no test of what is past it", mvnImportContexts+1)
	}
	if row.Type != model.ScopeRuntime || row.BuiltByTheRepository() {
		t.Errorf("scope %q, marked %v (ReactorVersion %q); want the scope it writes and no mark: one build reads lib from its systemPath",
			row.Type, row.BuiltByTheRepository(), row.ReactorVersion)
	}
}

// The pom's own declaration that a profile declares too. Maven puts the
// profile's declaration in its place where the profile is on, so the scope
// the row is stored with stays the one it writes. Where the pom's own
// declaration stands, the entry that manages it gives it its scope, and a
// system scope is read from a systemPath: the own row is not taken for a
// module of the build. Maven, with the entry at system: "[system]" with
// the profile on (macOS, a mac profile; a profile on by default) and with
// it off (a windows profile).
func TestTheMarkOfADeclarationAProfileDeclaresTooFollowsTheManagedScope(t *testing.T) {
	for _, c := range []struct {
		name, activation, ownDep, profileDep, entry string
		// ownMarked: the pom's own row is taken for a module of the build.
		ownMarked bool
	}{
		{"a machine profile that is on, managed system", "<activation><os><family>mac</family></os></activation>", scopeV, scopeV, scopeV + markSystem, false},
		{"a machine profile that is off, managed system", "<activation><os><family>windows</family></os></activation>", scopeV, scopeV, scopeV + markSystem, false},
		{"a profile on by default, managed system", "<activation><activeByDefault>true</activeByDefault></activation>", "", "", scopeV + markSystem, false},
		// The controls: managed at test, the own declaration is a module's
		// jar in a build that has it, and stays marked; so does one no
		// entry manages.
		{"a machine profile, managed test", "<activation><os><family>mac</family></os></activation>", scopeV, scopeV, scopeV + "<scope>test</scope>", true},
		{"a profile on by default, managed test", "<activation><activeByDefault>true</activeByDefault></activation>", "", "", scopeV + "<scope>test</scope>", true},
		{"a machine profile, no entry", "<activation><os><family>mac</family></os></activation>", scopeV, scopeV, "", true},
	} {
		t.Run(c.name, func(t *testing.T) {
			rootExtra := ""
			if c.entry != "" {
				rootExtra = edgeManaged(edgeDep("s1", "lib", c.entry))
			}
			root := writeTree(t, map[string]string{
				"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, rootExtra),
				"lib/pom.xml": edgeModule("s1", "lib", ""),
				"app/pom.xml": edgeModule("s1", "app", edgeDeps(edgeDep("s1", "lib", c.ownDep))+
					"<profiles><profile><id>p</id>"+c.activation+edgeDeps(edgeDep("s1", "lib", c.profileDep))+"</profile></profiles>"),
			})
			var rows []model.LibyearDep
			for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
				if d.Name == "s1:lib" {
					rows = append(rows, d)
				}
			}
			if len(rows) != 2 || rows[0].Version != "1.0" {
				t.Fatalf("rows for lib: %+v; want the pom's own at 1.0 and the profile's (the fixture moved)", rows)
			}
			if rows[0].Type != model.ScopeRuntime {
				t.Errorf("the pom's own declaration has scope %q; the profile's may stand in its place, so it keeps the scope it writes", rows[0].Type)
			}
			if got := rows[0].BuiltByTheRepository(); got != c.ownMarked {
				t.Errorf("the pom's own declaration: marked = %v (ReactorVersion %q), want %v", got, rows[0].ReactorVersion, c.ownMarked)
			}
		})
	}
}

// Two declarations of the pom that mean one dependency (the second writes
// its type as a property that is jar), under an entry at system. Maven
// gives the managed entry to the last of them, and the build resolves the
// first: its log has "s1:lib:jar:1.0 [compile]" under app and the build
// succeeds, lib taken from the reactor. So the first row, which is given
// no managed entry, is taken for a module of the build, and the last,
// which is given system, is not.
func TestTheEarlierOfTwoDeclarationsIsMarkedUnderAManagedSystemScope(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, edgeManaged(edgeDep("s1", "lib", scopeV+markSystem))),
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
	if rows[0].Type != model.ScopeRuntime || !rows[0].BuiltByTheRepository() {
		t.Errorf("the first declaration: scope %q, marked %v; Maven resolves it, at compile, from the reactor", rows[0].Type, rows[0].BuiltByTheRepository())
	}
	if rows[1].BuiltByTheRepository() {
		t.Errorf("the last declaration is marked (ReactorVersion %q) though the entry gives it system", rows[1].ReactorVersion)
	}
}
