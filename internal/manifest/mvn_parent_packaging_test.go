// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A pom that another pom may inherit from keeps the scope its dependencies
// write: a module has its parents' dependencies, each with the scope the
// module's OWN dependencyManagement gives it, and the one row, at the pom
// that declares the dependency, stands for them all. Which poms those are
// is told by the pom itself: Maven accepts as a parent only a pom whose
// <packaging> is written pom (Maven 3.10.3, a child of a pom with no
// <packaging>, with war, and with ${p} that a property sets to pom:
// "Invalid packaging for parent POM s1:par:1.0 (...), must be "pom" but is
// "jar"", "... but is "war"", "... but is "${p}""). So a pom packaged pom
// keeps the scopes it writes whether or not a pom that inherits from it is
// seen, and no search for heirs is made: a search misses the heir the
// reader cannot decode, the one under a pom it cannot decode, and the one
// in a directory it does not walk.

const parentHeirDeps = `<dependencyManagement><dependencies><dependency><groupId>s1</groupId><artifactId>lib</artifactId><version>1.0</version><scope>test</scope></dependency></dependencies></dependencyManagement><dependencies><dependency><groupId>s1</groupId><artifactId>lib</artifactId></dependency></dependencies>`

// parentHeirPom is a pom of group s1 whose parent is at the default place.
func parentHeirPom(declaration, parent, artifact, body string) string {
	return declaration + edgeHead + `<parent><groupId>s1</groupId><artifactId>` + parent + `</artifactId><version>1.0</version></parent>
<artifactId>` + artifact + `</artifactId>` + body + `</project>`
}

// The heir manages the dependency again, with no scope, so it has it at
// compile: Maven 3.10.3 logs "s1:lib:jar:1.0 [compile]" under the module
// app in each of these builds (BUILD SUCCESS: a pom in ISO-8859-15 or GBK
// is a pom to Maven, and so is a module in a directory named vendor). The
// parent's row is the only row for the dependency, and it is not test.
func TestAParentsRowKeepsItsScopeWhereTheHeirIsNotSeen(t *testing.T) {
	const remanages = `<dependencyManagement><dependencies><dependency><groupId>s1</groupId><artifactId>lib</artifactId><version>1.0</version></dependency></dependencies></dependencyManagement>`
	const latin9 = "<?xml version=\"1.0\" encoding=\"ISO-8859-15\"?>\n"
	root := func(modules ...string) string { return edgeRoot("s1", modules, "") }
	for _, c := range []struct {
		name, parent string
		files        map[string]string
	}{
		{"the heir is written in ISO-8859-15", "par/pom.xml", map[string]string{
			"pom.xml":         root("lib", "par", "par/app"),
			"par/pom.xml":     parentHeirPom("", "root", "par", edgePom+parentHeirDeps),
			"par/app/pom.xml": parentHeirPom(latin9, "par", "app", "<name>caf\xe9</name>"+remanages),
		}},
		{"the heir is written in GBK", "par/pom.xml", map[string]string{
			"pom.xml":         root("lib", "par", "par/app"),
			"par/pom.xml":     parentHeirPom("", "root", "par", edgePom+parentHeirDeps),
			"par/app/pom.xml": parentHeirPom("<?xml version=\"1.0\" encoding=\"GBK\"?>\n<!-- \xd6\xd0\xce\xc4 -->\n", "par", "app", remanages),
		}},
		{"a pom the reader cannot decode stands between it and its heir", "grand/pom.xml", map[string]string{
			"pom.xml":               root("lib", "grand", "grand/mid", "grand/mid/app"),
			"grand/pom.xml":         parentHeirPom("", "root", "grand", edgePom+parentHeirDeps),
			"grand/mid/pom.xml":     parentHeirPom(latin9, "grand", "mid", edgePom+"<name>caf\xe9</name>"),
			"grand/mid/app/pom.xml": parentHeirPom("", "mid", "app", remanages),
		}},
		{"the heir is in a directory the reader does not walk", "par/pom.xml", map[string]string{
			"pom.xml":                root("lib", "par", "par/vendor/app"),
			"par/pom.xml":            parentHeirPom("", "root", "par", edgePom+parentHeirDeps),
			"par/vendor/app/pom.xml": parentHeirPom("", "par", "app", remanages),
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			c.files["lib/pom.xml"] = edgeModule("s1", "lib", "")
			tree := writeTree(t, c.files)
			row := scopeDependency(t, tree, c.parent, "s1:lib")
			if row.Version != "1.0" || row.VersionSource != SourceManaged {
				t.Fatalf("the parent's row is %+v; want its managed version 1.0", row)
			}
			if row.Type != model.ScopeRuntime {
				t.Errorf("the parent's row has the scope %q; want the scope it writes (%q): Maven gives the module app \"s1:lib:jar:1.0 [compile]\"", row.Type, model.ScopeRuntime)
			}
			// What it asks the build for is its own, as it was: the entry
			// that manages it says test, and lib is a module of the build.
			if !row.BuiltByTheRepository() {
				t.Errorf("the parent's row is not taken for a module of the build; it was, and the scope it keeps changes nothing of that")
			}
		})
	}
}

// The packaging says which rows keep the scope they write, with an heir in
// sight or with none. A pom that is no parent to Maven takes the scope its
// entry gives, also where a pom of the clone names it as its parent: Maven
// refuses that pom's build with the lines above, so there is no module
// whose scope the row could misstate. A packaging written with a property
// is not decided here, and keeps the written scope.
func TestThePackagingSaysWhetherAPomsRowsKeepTheScopeTheyWrite(t *testing.T) {
	for _, c := range []struct {
		name, packaging, props string
		want                   string
	}{
		{"pom", "<packaging>pom</packaging>", "", model.ScopeRuntime},
		{"pom, with white space", "<packaging> pom\n</packaging>", "", model.ScopeRuntime},
		{"a property set to pom", "<packaging>${p}</packaging>", "<properties><p>pom</p></properties>", model.ScopeRuntime},
		{"a property set to jar", "<packaging>${p}</packaging>", "<properties><p>jar</p></properties>", model.ScopeRuntime},
		{"a property nothing sets", "<packaging>${nope}</packaging>", "", model.ScopeRuntime},
		{"none written, which is jar", "", "", model.ScopeTest},
		{"jar", "<packaging>jar</packaging>", "", model.ScopeTest},
		{"war", "<packaging>war</packaging>", "", model.ScopeTest},
		{"POM, which is not pom to Maven", "<packaging>POM</packaging>", "", model.ScopeTest},
	} {
		for _, heir := range []bool{false, true} {
			name := c.name + ", no pom names it as its parent"
			files := map[string]string{
				"pom.xml":     edgeRoot("s1", []string{"lib", "par"}, ""),
				"lib/pom.xml": edgeModule("s1", "lib", ""),
				"par/pom.xml": parentHeirPom("", "root", "par", c.packaging+c.props+parentHeirDeps),
			}
			if heir {
				name = c.name + ", a pom names it as its parent"
				files["pom.xml"] = edgeRoot("s1", []string{"lib", "par", "par/app"}, "")
				files["par/app/pom.xml"] = parentHeirPom("", "par", "app", "")
			}
			t.Run(name, func(t *testing.T) {
				tree := writeTree(t, files)
				row := scopeDependency(t, tree, "par/pom.xml", "s1:lib")
				if row.Version != "1.0" {
					t.Fatalf("the row is %+v; want its managed version 1.0", row)
				}
				if row.Type != c.want {
					t.Errorf("scope %q, want %q", row.Type, c.want)
				}
				literalCompare(t, tree, []string{"lib/pom.xml", "par/pom.xml", "pom.xml"}, nil, name)
			})
		}
	}
}

// A row that keeps the scope it writes asks the build for what its own
// entry says, as it did: an entry at system keeps it from being taken for
// a module of the build, in a pom packaged pom as in any other.
func TestARowThatKeepsItsScopeStillAsksTheBuildByItsEntry(t *testing.T) {
	for _, c := range []struct {
		name, scope string
		marked      bool
	}{
		{"managed at test", "<scope>test</scope>", true},
		{"managed at system", "<scope>system</scope><systemPath>/nosuch/lib.jar</systemPath>", false},
	} {
		tree := writeTree(t, map[string]string{
			"pom.xml":     edgeRoot("s1", []string{"lib", "par"}, ""),
			"lib/pom.xml": edgeModule("s1", "lib", ""),
			"par/pom.xml": parentHeirPom("", "root", "par", edgePom+edgeManaged(edgeDep("s1", "lib", scopeV+c.scope))+edgeDeps(edgeDep("s1", "lib", ""))),
		})
		row := scopeDependency(t, tree, "par/pom.xml", "s1:lib")
		if row.Type != model.ScopeRuntime {
			t.Errorf("%s: scope %q, want the scope it writes", c.name, row.Type)
		}
		if got := row.BuiltByTheRepository(); got != c.marked {
			t.Errorf("%s: taken for a module of the build = %v, want %v", c.name, got, c.marked)
		}
	}
}
