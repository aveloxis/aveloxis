// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The scope of a dependency that modules INHERIT. A module has its
// parents' dependencies, each with the scope the module's OWN effective
// dependencyManagement gives it, and that is not always the scope the pom
// that declares the dependency gives it. The reader stores an inherited
// dependency once, as a row of the declaring pom, so one row stands for
// the declaring pom and for every module below it: such a row keeps the
// scope it writes, and takes no managed one.
//
// The trees: root (an aggregator) lists lib, par and any BOM; par is the
// parent of mid and app2; mid is the parent of app. par declares s1:lib.
// Every "maven" below is Maven 3.10.3's answer (`mvn -o -X -fae
// test-compile`, a private local repository): the scope its debug log
// prints for s1:lib under app and under app2.

// inheritScopeTree is that tree, with a body for par, mid, app and app2 and
// the BOMs given (by artifact: each is a module of the root).
func inheritScopeTree(par, mid, app, app2 string, boms map[string]string) map[string]string {
	child := func(parent, artifact, packaging, modules, body string) string {
		return edgeHead + `<parent><groupId>s1</groupId><artifactId>` + parent + `</artifactId><version>1.0</version></parent>
<artifactId>` + artifact + `</artifactId>` + packaging + modules + body + `</project>`
	}
	modules := []string{"lib"}
	files := map[string]string{
		"lib/pom.xml":         edgeModule("s1", "lib", ""),
		"par/pom.xml":         child("root", "par", edgePom, "<modules><module>mid</module><module>app2</module></modules>", par),
		"par/mid/pom.xml":     child("par", "mid", edgePom, "<modules><module>app</module></modules>", mid),
		"par/mid/app/pom.xml": child("mid", "app", "", "", app),
		"par/app2/pom.xml":    child("par", "app2", "", "", app2),
	}
	for artifact, body := range boms {
		modules = append(modules, artifact)
		files[artifact+"/pom.xml"] = edgeAlone("s1", artifact, edgePom+body)
	}
	files["pom.xml"] = edgeRoot("s1", append(modules, "par"), "")
	return files
}

func TestADependencyOtherPomsInheritKeepsTheScopeItWrites(t *testing.T) {
	const test = "<scope>test</scope>"
	lib := func(inner string) string { return edgeDep("s1", "lib", inner) }
	imports := func(artifact string) string { return edgeManaged(edgeDep("s1", artifact, edgeImport)) }
	for _, c := range []struct {
		name string
		// maven is the scope Maven gives s1:lib under app, and under app2.
		maven          string
		par, mid, app2 string
		boms           map[string]string
		// wantType is the scope of par's row; marked whether it is taken
		// for a module of the build (lib is one, at 1.0).
		wantType string
		marked   bool
		// wantApp2 is the scope of app2's own row for lib, when it has one.
		wantApp2 string
	}{
		{name: "a module below manages it again, with no scope", maven: "app [compile], app2 [test]",
			par: edgeManaged(lib(scopeV+test)) + edgeDeps(lib("")), mid: edgeManaged(lib(scopeV)),
			wantType: model.ScopeRuntime, marked: true},
		{name: "a module below manages it again, at compile", maven: "app [compile], app2 [test]",
			par: edgeManaged(lib(scopeV+test)) + edgeDeps(lib("")), mid: edgeManaged(lib(scopeV + "<scope>compile</scope>")),
			wantType: model.ScopeRuntime, marked: true},
		{name: "a module below sets the property the entry's scope is written with", maven: "app [compile], app2 [test]",
			par: "<properties><s>test</s></properties>" + edgeManaged(lib(scopeV+"<scope>${s}</scope>")) + edgeDeps(lib("")),
			mid: "<properties><s>compile</s></properties>", wantType: model.ScopeRuntime, marked: true},
		{name: "a module below imports a BOM that stands before the parent's", maven: "app [compile], app2 [test]",
			par: imports("boma") + edgeDeps(lib("")), mid: imports("bomb"),
			boms:     map[string]string{"boma": edgeManaged(lib(scopeV + test)), "bomb": edgeManaged(lib(scopeV))},
			wantType: model.ScopeRuntime, marked: true},
		// Nothing below changes anything, and every module has it at test:
		// the row still keeps the scope it writes. What a module below does
		// is not worked out, so the row says no more than the declaration.
		{name: "nothing below changes it", maven: "app [test], app2 [test]",
			par: edgeManaged(lib(scopeV+test)) + edgeDeps(lib("")), wantType: model.ScopeRuntime, marked: true},
		// The other way round: the parent's declaration is managed nowhere
		// above, and a module below manages it at test.
		{name: "only a module below manages it", maven: "app [test], app2 [compile]",
			par: edgeDeps(lib(scopeV)), mid: edgeManaged(lib(scopeV + test)), wantType: model.ScopeRuntime, marked: true},
		// A scope the declaration writes is every module's.
		{name: "the declaration writes its scope", maven: "app [test], app2 [test]",
			par: edgeDeps(lib(scopeV + test)), mid: edgeManaged(lib(scopeV + "<scope>provided</scope>")), wantType: model.ScopeTest, marked: true},
		// The mark is set by the scope the declaring pom's own entry gives,
		// as it was: system there keeps the row unmarked (app2's build ends
		// "Could not resolve dependencies", the systemPath not being there).
		{name: "the parent manages it at system, a module below at compile", maven: "app [compile], app2 [system]",
			par: edgeManaged(lib(scopeV+"<scope>system</scope><systemPath>${project.basedir}/nosuch.jar</systemPath>")) + edgeDeps(lib("")),
			mid: edgeManaged(lib(scopeV)), wantType: model.ScopeRuntime, marked: false},
		// The control: a pom no pom inherits from takes the managed scope,
		// as before. app2 declares lib itself.
		{name: "a module declares it itself", maven: "app2 [test] (its own declaration)",
			par: edgeManaged(lib(scopeV + test)), app2: edgeDeps(lib("")), wantApp2: model.ScopeTest},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, inheritScopeTree(c.par, c.mid, "", c.app2, c.boms))
			if c.wantApp2 != "" {
				row := scopeDependency(t, root, "par/app2/pom.xml", "s1:lib")
				if row.Version != "1.0" || row.Type != c.wantApp2 || !row.BuiltByTheRepository() {
					t.Errorf("app2's own row: version %q, scope %q, marked %v; want 1.0, %s and marked (Maven: %s)",
						row.Version, row.Type, row.BuiltByTheRepository(), c.wantApp2, c.maven)
				}
				return
			}
			row := scopeDependency(t, root, "par/pom.xml", "s1:lib")
			if row.Version != "1.0" {
				t.Fatalf("par's row for lib is %+v; the case needs its version decided", row)
			}
			if row.Type != c.wantType {
				t.Errorf("scope %q, want %q: the row stands for app and app2 too (Maven: %s)", row.Type, c.wantType, c.maven)
			}
			if got := row.BuiltByTheRepository(); got != c.marked {
				t.Errorf("taken for a module of the build = %v (ReactorVersion %q), want %v (Maven: %s)", got, row.ReactorVersion, c.marked, c.maven)
			}
		})
	}
}

// The entry's key written with the project's own group, which a module
// below changes: in par (group s1) the entry manages s1:lib at test; mid
// gives itself the group s2, so the same entry manages s2:lib there and
// the inherited s1:lib is managed by nothing. Maven: "s1:lib:jar:1.0
// [compile]" under s2:app, "[test]" under s1:app2.
func TestADependencyOtherPomsInheritKeepsItsScopeWhateverAnEntryIsKeyedBy(t *testing.T) {
	files := inheritScopeTree(edgeManaged(edgeDep("${project.groupId}", "lib", scopeV+"<scope>test</scope>"))+edgeDeps(edgeDep("s1", "lib", scopeV)), "", "", "", nil)
	files["par/mid/pom.xml"] = edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version></parent>
<groupId>s2</groupId><artifactId>mid</artifactId>` + edgePom + `<modules><module>app</module></modules></project>`
	files["par/mid/app/pom.xml"] = edgeHead + `<parent><groupId>s2</groupId><artifactId>mid</artifactId><version>1.0</version></parent>
<artifactId>app</artifactId></project>`
	root := writeTree(t, files)
	row := scopeDependency(t, root, "par/pom.xml", "s1:lib")
	if row.Version != "1.0" || row.Type != model.ScopeRuntime {
		t.Errorf("par's row: version %q, scope %q; want 1.0 and the scope it writes (runtime)", row.Version, row.Type)
	}
}

// Whether a pom may be inherited from is told by the pom itself (its
// packaging: pomMayBeAParent), with no look at the poms that name it and
// no request to a repository, so it is the same whatever order the poms
// are read in and however a child names it: by the default place, by a
// relative path, by coordinates alone, by a place where it is not, at
// another version, or not at all. par is packaged pom and keeps the scope
// it writes in each. (Before, the poms that name a pom were looked for, and
// par took its managed scope where none was found; a pom the reader cannot
// decode is not found.)
func TestWhichPomsAreInheritedFromIsReadFromTheTreeAlone(t *testing.T) {
	const test = "<scope>test</scope>"
	lib := func(inner string) string { return edgeDep("s1", "lib", inner) }
	par := edgeAlone("s1", "par", edgePom+edgeManaged(lib(scopeV+test))+edgeDeps(lib("")))
	kid := func(relativePath string) string {
		return edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version>` + relativePath + `</parent>
<artifactId>kid</artifactId></project>`
	}
	for _, c := range []struct {
		name, kid string
	}{
		{"no pom names it as its parent", edgeAlone("s1", "kid", "")},
		{"a pom names its coordinates, and the default place holds another pom", kid("")},
		{"a pom names it by a relative path", kid("<relativePath>../par</relativePath>")},
		{"a pom names it by a relative path to the file", kid("<relativePath>../par/pom.xml</relativePath>")},
		{"a pom names its coordinates and no place", kid("<relativePath/>")},
		{"a pom names its coordinates and a place where it is not", kid("<relativePath>../nowhere</relativePath>")},
		{"a pom names another version of it, at its place", strings.Replace(kid("<relativePath>../par</relativePath>"), "<version>1.0</version>", "<version>9.9</version>", 1)},
	} {
		t.Run(c.name, func(t *testing.T) {
			files := map[string]string{
				"pom.xml":     edgeRoot("s1", []string{"lib", "par", "kid"}, ""),
				"lib/pom.xml": edgeModule("s1", "lib", ""),
				"par/pom.xml": par,
				"kid/pom.xml": c.kid,
			}
			root := writeTree(t, files)
			want := model.ScopeRuntime
			// Read first, and read after the pom that names it: the answer
			// is the pom's, not the order's; and no repository is asked.
			for _, first := range []string{"par/pom.xml", "kid/pom.xml"} {
				src := &fakePoms{}
				w := NewWalk(root, nil)
				w.SetPomSource(src)
				defer func() {
					for _, asked := range src.asked {
						if asked == "s1:par:1.0" || asked == "s1:par:9.9" {
							continue // kid's own parent, asked for kid's own reading
						}
						t.Errorf("read after %s: asked a repository for %s", first, asked)
					}
				}()
				w.Read(filepath.Join(root, filepath.FromSlash(first)), Options{})
				d := w.Read(filepath.Join(root, "par", "pom.xml"), Options{})
				var row *model.LibyearDep
				for i := range d.Deps {
					if d.Deps[i].Name == "s1:lib" && !d.Deps[i].ManagedEntry {
						row = &d.Deps[i]
					}
				}
				if row == nil || row.Version != "1.0" {
					t.Fatalf("read after %s: par's row for lib is %+v (the fixture moved)", first, row)
				}
				if row.Type != want {
					t.Errorf("read after %s: scope %q, want %q", first, row.Type, want)
				}
			}
		})
	}
}

// A pom inherited from only through a parent file that is not named pom.xml
// and that no pom lists as a module: m's parent is par/sub/parent.xml, whose
// parent is par. par declares s1:lib and manages it at test; parent.xml
// manages it again with no scope. Maven: "s1:lib:jar:1.0 [compile]" under
// m. par is a pom m inherits from, though no pom the walk lists names it.
func TestAPomInheritedFromThroughAParentFileOfAnotherName(t *testing.T) {
	lib := func(inner string) string { return edgeDep("s1", "lib", inner) }
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "par", "par/sub/m"}, ""),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"par/pom.xml": edgeAlone("s1", "par", edgePom+edgeManaged(lib(scopeV+"<scope>test</scope>"))+edgeDeps(lib(""))),
		"par/sub/parent.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version><relativePath>../pom.xml</relativePath></parent>
<artifactId>sub</artifactId>` + edgePom + edgeManaged(lib(scopeV)) + `</project>`,
		"par/sub/m/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>sub</artifactId><version>1.0</version><relativePath>../parent.xml</relativePath></parent>
<artifactId>m</artifactId></project>`,
	})
	row := scopeDependency(t, root, "par/pom.xml", "s1:lib")
	if row.Version != "1.0" || row.Type != model.ScopeRuntime {
		t.Errorf("par's row: version %q, scope %q; want 1.0 and the scope it writes (Maven: [compile] under m)", row.Version, row.Type)
	}
}

// Two poms that each name the other as their parent (Maven refuses such a
// build): working out which poms are inherited from ends, and both are.
func TestPomsThatInheritFromEachOtherAreReadAndKeepTheirScopes(t *testing.T) {
	lib := func(inner string) string { return edgeDep("s1", "lib", inner) }
	pom := func(artifact, parent string) string {
		return edgeHead + `<parent><groupId>s1</groupId><artifactId>` + parent + `</artifactId><version>1.0</version><relativePath>../` + parent + `</relativePath></parent>
<groupId>s1</groupId><artifactId>` + artifact + `</artifactId><version>1.0</version>` + edgePom +
			edgeManaged(lib(scopeV+"<scope>test</scope>")) + edgeDeps(lib("")) + `</project>`
	}
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "a", "b"}, ""),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"a/pom.xml":   pom("a", "b"),
		"b/pom.xml":   pom("b", "a"),
	})
	for _, rel := range []string{"a/pom.xml", "b/pom.xml"} {
		if row := scopeDependency(t, root, rel, "s1:lib"); row.Type != model.ScopeRuntime {
			t.Errorf("%s: scope %q; the other pom inherits from it, so its row keeps the scope it writes", rel, row.Type)
		}
	}
}

// The file a child names as its parent is there and cannot be read (it is
// no well-formed XML), and another pom of the clone gives itself the
// parent's coordinates. That pom is packaged pom and keeps the scope it
// writes, as every such pom does: what the unread file is, and whether the
// child's real parent is the other pom, is not asked. (This test used to
// say the other pom takes its managed scope, on the ground that a file the
// reader cannot read is one Maven refuses. That is not so: a pom in an
// encoding the reader does not decode is unread here and built by Maven;
// TestAParentsRowKeepsItsScopeWhereTheHeirIsNotSeen has those.)
func TestAPomPackagedPomKeepsItsScopeWhereTheParentAChildNamesCannotBeRead(t *testing.T) {
	lib := func(inner string) string { return edgeDep("s1", "lib", inner) }
	root := writeTree(t, map[string]string{
		"pom.xml":       edgeRoot("s1", []string{"lib", "other", "kid"}, ""),
		"lib/pom.xml":   edgeModule("s1", "lib", ""),
		"other/pom.xml": edgeAlone("s1", "par", edgePom+edgeManaged(lib(scopeV+"<scope>test</scope>"))+edgeDeps(lib(""))),
		// Not a pom Maven's reader accepts.
		"par/pom.xml": "<project><artifactId>par</artifactId",
		"kid/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version><relativePath>../par</relativePath></parent>
<artifactId>kid</artifactId></project>`,
	})
	if row := scopeDependency(t, root, "other/pom.xml", "s1:lib"); row.Version != "1.0" || row.Type != model.ScopeRuntime {
		t.Errorf("the pom with the parent's coordinates elsewhere: version %q, scope %q; want 1.0 and the scope it writes", row.Version, row.Type)
	}
}

// Working out which poms are inherited from looks at no file the reader had
// not looked at already, so it changes no other answer, whichever pom is
// read first. Here k's parent is a file of another name that cannot be
// parsed and that, by what can be made out of it, may be the BOM a imports,
// which no repository has: what that BOM says is not known, and a's
// dependency says so (inherited_lookup_failed) whether a or k is read
// first, as it did before poms were asked whether one inherits from them.
func TestAnUnreadParentFileIsKnownWhicheverPomIsReadFirst(t *testing.T) {
	files := map[string]string{
		"pom.xml": edgeRoot("s1", []string{"a", "k"}, ""),
		"a/pom.xml": edgeModule("s1", "a", edgeManaged(edgeDep("s1", "gone", edgeImport))+
			edgeDeps(edgeDep("g", "x", ""))),
		"k/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>gone</artifactId><version>1.0</version><relativePath>../odd/parent.xml</relativePath></parent>
<artifactId>k</artifactId></project>`,
		// Not a pom Maven's reader accepts; its start names s1:gone:1.0.
		"odd/parent.xml": `<project><groupId>s1</groupId><artifactId>gone</artifactId><version>1.0</version><packaging>pom</packaging><oops`,
	}
	reasons := map[string]string{}
	for _, first := range []string{"a/pom.xml", "k/pom.xml"} {
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		// Every repository answers that it has no such pom.
		w.SetPomSource(&fakePoms{})
		w.Read(filepath.Join(root, filepath.FromSlash(first)), Options{})
		d := w.Read(filepath.Join(root, "a", "pom.xml"), Options{})
		for _, dep := range d.Deps {
			if dep.Name == "g:x" {
				if dep.Version != "" {
					t.Fatalf("read after %s: g:x has the version %q; nothing manages it (the fixture moved)", first, dep.Version)
				}
				reasons[first] = dep.VersionReason
			}
		}
	}
	if reasons["a/pom.xml"] != model.VersionReasonInheritedLookupFailed || reasons["k/pom.xml"] != model.VersionReasonInheritedLookupFailed {
		t.Errorf("the reason of a's dependency, a read first: %q; k read first: %q; want inherited_lookup_failed both times",
			reasons["a/pom.xml"], reasons["k/pom.xml"])
	}
}
