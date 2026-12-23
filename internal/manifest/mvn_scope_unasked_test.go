// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The scope a dependencyManagement entry gives is read without asking a
// package repository for anything. A dependency that writes no version has
// always asked for the entry that manages it, and that question asks for
// the parents and BOMs it needs. A dependency that writes its version
// asks only for the scope, and that question follows an import only into a
// pom of the repository whose parents are all at the places their children
// name; any other pom is not known to it. So reading a scope changes
// neither which parents and BOMs an analysis asks for nor when, and an
// analysis that reaches its limit of coordinates stops where it did before
// scopes were read.

const unaskedHead = `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>`

// unaskedPom is a pom of a repository (not of the clone), as fetched.
func unaskedPom(t *testing.T, artifact, body string) *RemotePom {
	t.Helper()
	pom, err := ParseRemotePom(unaskedHead + `<groupId>far</groupId><artifactId>` + artifact + `</artifactId><version>1.0</version><packaging>pom</packaging>` + body + `</project>`)
	if err != nil {
		t.Fatal(err)
	}
	return pom
}

func unaskedImport(group, artifact string) string {
	return edgeDep(group, artifact, edgeImport)
}

// One pom's dependencies all write their versions, under imports of BOMs
// that are on a repository; a pom read after it needs a fetched parent for
// a version. What is asked, and in what order, is what 0.30.3 asked (its
// own run of this tree): while the poms are read, the parent alone; the
// BOMs when the trees are settled. With a limit of three coordinates the
// parent is still asked first, and the dependency it manages has its
// version.
func TestReadingAScopeAsksForNothingAVersionDoesNotNeed(t *testing.T) {
	imports := ""
	poms := map[string]*RemotePom{"far:parent:1.0": unaskedPom(t, "parent", edgeManaged(edgeDep("g", "m", "<version>2.0</version>")))}
	var boms []string
	for i := 1; i <= 5; i++ {
		name := fmt.Sprintf("x%d", i)
		imports += unaskedImport("far", name)
		poms["far:"+name+":1.0"] = unaskedPom(t, name, "")
		boms = append(boms, "far:"+name+":1.0")
	}
	files := map[string]string{
		"pom.xml": edgeRoot("s1", []string{"a", "b"}, ""),
		// a: every dependency writes its version.
		"a/pom.xml": edgeAlone("s1", "a", edgeManaged(imports)+edgeDeps(edgeDep("org.x", "one", scopeV))),
		// b: its parent is on a repository, and manages g:m.
		"b/pom.xml": unaskedHead + `<parent><groupId>far</groupId><artifactId>parent</artifactId><version>1.0</version><relativePath/></parent>
<groupId>s1</groupId><artifactId>b</artifactId><version>1.0</version>` + edgeDeps(edgeDep("g", "m", "")) + `</project>`,
	}
	for _, c := range []struct {
		limit                 int
		wantReading, wantRest []string
	}{
		{0, []string{"far:parent:1.0"}, boms},
		{3, []string{"far:parent:1.0"}, boms[:2]},
	} {
		root := writeTree(t, files)
		src := &fakePoms{poms: poms}
		w := NewWalk(root, nil)
		w.SetPomSource(src)
		if c.limit > 0 {
			w.SetRemotePomLimit(c.limit)
		}
		var all []model.LibyearDep
		var gm *model.LibyearDep
		for _, rel := range []string{"a/pom.xml", "b/pom.xml", "pom.xml"} {
			d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
			for i := range d.Deps {
				d.Deps[i].ManifestPath = rel
				if d.Deps[i].Name == "g:m" {
					gm = &d.Deps[i]
				}
			}
			all = append(all, d.Deps...)
		}
		reading := append([]string(nil), src.asked...)
		w.SettleMavenManaged(all)
		if !reflect.DeepEqual(reading, c.wantReading) {
			t.Errorf("limit %d: asked while the poms were read: %v; want %v, as 0.30.3 asked", c.limit, reading, c.wantReading)
		}
		if rest := src.asked[len(reading):]; len(reading) <= len(src.asked) && !reflect.DeepEqual(append([]string(nil), rest...), append([]string(nil), c.wantRest...)) {
			t.Errorf("limit %d: asked when the trees were settled: %v; want %v, as 0.30.3 asked", c.limit, rest, c.wantRest)
		}
		if gm == nil || gm.Version != "2.0" || gm.VersionReason != "" {
			t.Errorf("limit %d: b's dependency g:m is %+v; want 2.0 from its fetched parent, as in 0.30.3", c.limit, gm)
		}
	}
}

// A tree in which only questions for a scope could ask a repository: every
// dependency writes its version, and the poms of the repository that are
// read have their parents in the clone. Its imports are a BOM that is on a
// repository, a BOM of the clone that imports one, a BOM of the clone
// whose parent is on a repository, and a coordinate nothing has. Nothing
// is asked while the poms are read, by the reader or by the stages written
// literally; the settling of the trees asks, as it always did.
func TestAQuestionForAScopeAsksNoRepository(t *testing.T) {
	lib := edgeDep("s1", "lib", scopeV)
	files := map[string]string{
		"pom.xml": edgeRoot("s1", []string{"lib", "inner", "orphan", "app", "app2"},
			edgeManaged(unaskedImport("far", "rootbom"))),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		// A BOM of the clone that imports a BOM of a repository.
		"inner/pom.xml": edgeAlone("s1", "inner", edgePom+edgeManaged(unaskedImport("far", "nested"), edgeDep("g", "other", scopeV))),
		// A BOM of the clone whose parent is on a repository.
		"orphan/pom.xml": unaskedHead + `<parent><groupId>far</groupId><artifactId>orphanparent</artifactId><version>1.0</version><relativePath/></parent>
<groupId>s1</groupId><artifactId>orphan</artifactId><version>1.0</version>` + edgePom + edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>")) + `</project>`,
		"app/pom.xml": edgeModule("s1", "app", edgeManaged(unaskedImport("far", "fbom"), unaskedImport("s1", "inner"),
			unaskedImport("s1", "orphan"), unaskedImport("far", "nowhere"))+edgeDeps(lib, edgeDep("g", "other", scopeV), edgeDep("g", "third", scopeV))),
		"app2/pom.xml": edgeModule("s1", "app2", edgeDeps(lib)+
			"<profiles><profile><id>p</id>"+edgeDeps(edgeDep("g", "fourth", scopeV))+"</profile></profiles>"),
	}
	poms := map[string]*RemotePom{}
	for _, name := range []string{"rootbom", "nested", "fbom", "orphanparent"} {
		poms["far:"+name+":1.0"] = unaskedPom(t, name, edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>")))
	}
	rels := []string{"app/pom.xml", "app2/pom.xml", "inner/pom.xml", "lib/pom.xml", "orphan/pom.xml", "pom.xml"}
	// The poms the reader reads rows of with no question but a scope's: all
	// but orphan, whose own parent is asked for whenever it is read.
	scopeOnly := []string{"app/pom.xml", "app2/pom.xml", "inner/pom.xml", "lib/pom.xml", "pom.xml"}

	root := writeTree(t, files)
	src := &fakePoms{poms: poms}
	w := NewWalk(root, nil)
	w.SetPomSource(src)
	var all []model.LibyearDep
	rows := 0
	for _, rel := range scopeOnly {
		d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
		for i := range d.Deps {
			d.Deps[i].ManifestPath = rel
			if !d.Deps[i].ManagedEntry {
				rows++
			}
		}
		all = append(all, d.Deps...)
	}
	if rows < 5 {
		t.Fatalf("%d dependency rows read: the fixture moved", rows)
	}
	if len(src.asked) != 0 {
		t.Errorf("the reader asked for %v while reading poms whose dependencies all write their versions; a question for a scope asks no repository", src.asked)
	}
	// The control: the source is there to be asked, and the settling asks it.
	d := w.Read(filepath.Join(root, "orphan", "pom.xml"), Options{})
	for i := range d.Deps {
		d.Deps[i].ManifestPath = "orphan/pom.xml"
	}
	w.SettleMavenManaged(append(all, d.Deps...))
	asked := append([]string(nil), src.asked...)
	sort.Strings(asked)
	if want := []string{"far:fbom:1.0", "far:nested:1.0", "far:nowhere:1.0", "far:orphanparent:1.0", "far:rootbom:1.0"}; !reflect.DeepEqual(asked, want) {
		t.Errorf("asked once the trees were settled: %v; want %v (the fixture moved, or the settling asks otherwise)", asked, want)
	}

	// The stages written literally ask nothing for a scope either.
	lsrc := &fakePoms{poms: poms}
	lw := NewWalk(root, nil)
	lw.SetPomSource(lsrc)
	for _, rel := range scopeOnly {
		path := filepath.Join(root, filepath.FromSlash(rel))
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		literalRead(lw.pom, path, string(content))
	}
	if len(lsrc.asked) != 0 {
		t.Errorf("the literal stages asked for %v while reading the same poms", lsrc.asked)
	}
	// And they give the rows the reader gives, with the same source.
	literalCompare(t, root, rels, &fakePoms{poms: poms}, "the tree of scope questions")
}

// What a question for a scope makes of an import must not depend on what a
// repository said of it to another question. The parent imports a
// coordinate that no pom of the clone has and that the repositories answer
// "not found" for, and then a BOM of the clone that manages lib at test.
// A version-less dependency elsewhere asks for the missing import, and the
// walk remembers that it leads nowhere. A dependency on lib that writes
// its version cannot know that without asking: to it the missing import is
// not known, and what stands behind it gives no scope. Its row keeps the
// scope it writes whether it is read before the other question or after
// it. (Maven refuses this build: "Non-resolvable import POM".)
func TestAScopeQuestionDoesNotUseWhatARepositorySaidOfAnImport(t *testing.T) {
	for _, entry := range []string{
		// The BOM behind the missing import manages lib at test;
		scopeV + "<scope>test</scope>",
		// or with an entry that cannot say at what version, at system:
		// met by a question, such an entry leaves the row not taken for a
		// module of the build. A question that is over before the BOM
		// does not meet it.
		"<scope>system</scope><systemPath>/nosuch/lib.jar</systemPath>",
	} {
		scopeQuestionInEitherOrder(t, entry)
	}
}

func scopeQuestionInEitherOrder(t *testing.T, entry string) {
	t.Helper()
	files := map[string]string{
		"pom.xml": edgeRoot("s1", []string{"lib", "bom", "first", "second"},
			edgeManaged(unaskedImport("far", "nowhere"), unaskedImport("s1", "bom"))),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"bom/pom.xml": edgeAlone("s1", "bom", edgePom+edgeManaged(edgeDep("s1", "lib", entry))),
		// first: a dependency with no version, which nothing manages.
		"first/pom.xml": edgeModule("s1", "first", edgeDeps(edgeDep("g", "unmanaged", ""))),
		// second: lib with its version, and no scope.
		"second/pom.xml": edgeModule("s1", "second", edgeDeps(edgeDep("s1", "lib", scopeV))),
	}
	for _, order := range [][]string{{"first/pom.xml", "second/pom.xml"}, {"second/pom.xml", "first/pom.xml"}} {
		root := writeTree(t, files)
		src := &fakePoms{}
		w := NewWalk(root, nil)
		w.SetPomSource(src)
		var row *model.LibyearDep
		for _, rel := range order {
			for _, d := range w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{}).Deps {
				if d.Name == "s1:lib" {
					row = &d
				}
			}
		}
		if row == nil || row.Version != "1.0" {
			t.Fatalf("read in the order %v: second's row for lib is %+v (the fixture moved)", order, row)
		}
		if !reflect.DeepEqual(src.asked, []string{"far:nowhere:1.0"}) {
			t.Fatalf("read in the order %v: asked %v; want the missing import asked once, for first's version (the fixture moved)", order, src.asked)
		}
		if row.Type != model.ScopeRuntime {
			t.Errorf("read in the order %v: scope %q; the import before the BOM is not known to a question for a scope, in either order", order, row.Type)
		}
		if !row.BuiltByTheRepository() {
			t.Errorf("read in the order %v: not taken for a module of the build; the question is over at the import it cannot follow, in either order, and the row is what it writes", order)
		}
		literalCompare(t, root, []string{"bom/pom.xml", "first/pom.xml", "lib/pom.xml", "pom.xml", "second/pom.xml"}, &fakePoms{}, "the missing import before the BOM")
	}
	// The same in ONE pom, the two dependencies in either order.
	for _, deps := range []string{
		edgeDeps(edgeDep("g", "unmanaged", ""), edgeDep("s1", "lib", scopeV)),
		edgeDeps(edgeDep("s1", "lib", scopeV), edgeDep("g", "unmanaged", "")),
	} {
		files["second/pom.xml"] = edgeModule("s1", "second", deps)
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		w.SetPomSource(&fakePoms{})
		for _, d := range w.Read(filepath.Join(root, "second", "pom.xml"), Options{}).Deps {
			if d.Name == "s1:lib" && (d.Type != model.ScopeRuntime || !d.BuiltByTheRepository()) {
				t.Errorf("dependencies %s: scope %q, taken for a module of the build = %v; want the scope it writes and the mark, whichever dependency is written first", deps, d.Type, d.BuiltByTheRepository())
			}
		}
	}
}

// What a row gets where a pom on the way to its entry is no file of the
// repository. Each "maven" is Maven 3.10.3's line for s1:lib under app
// (`mvn -o -X test-compile`, the poms of group far installed in its local
// repository): Maven reads them all. The reader gives a dependency that
// writes its version a managed scope only where it finds the entry without
// asking; a dependency that writes no version asks for its version as it
// always did, and has the scope with it where the entry that answers is a
// file of the repository. An entry of a fetched pom gives no scope (its
// stored copy keeps none), so the row keeps the scope it writes and is not
// taken for a module of the build: the entry may say system.
func TestTheScopeWhereAPomOnTheWayIsNoFileOfTheRepository(t *testing.T) {
	const test = "<scope>test</scope>"
	lib := func(inner string) string { return edgeDep("s1", "lib", inner) }
	fetchedChild := func(parent, body string) string {
		return unaskedHead + `<parent><groupId>far</groupId><artifactId>` + parent + `</artifactId><version>1.0</version><relativePath/></parent>
<groupId>s1</groupId><artifactId>app</artifactId><version>1.0</version>` + body + `</project>`
	}
	poms := map[string]*RemotePom{
		"far:fbom:1.0":      unaskedPom(t, "fbom", edgeManaged(lib(scopeV+test))),
		"far:fnone:1.0":     unaskedPom(t, "fnone", edgeManaged(edgeDep("g", "zzz", "<version>9</version>"))),
		"far:fpar-test:1.0": unaskedPom(t, "fpar-test", edgeManaged(lib(scopeV+test))),
		"far:fpar-sys:1.0":  unaskedPom(t, "fpar-sys", edgeManaged(lib(scopeV+"<scope>system</scope><systemPath>/nosuch/lib.jar</systemPath>"))),
		"far:fpar-none:1.0": unaskedPom(t, "fpar-none", edgeManaged(edgeDep("g", "zzz", "<version>9</version>"))),
	}
	cloneBOM := edgeAlone("s1", "bom", edgePom+edgeManaged(lib(scopeV+test)))
	for _, c := range []struct {
		name, maven string
		// app is the module with dep in the place of its dependency on lib.
		app func(dep string) string
		// What the row is where the dependency writes its version, and
		// where it writes none.
		wantType, wantTypeNoVersion string
		marked, markedNoVersion     bool
	}{
		{name: "a fetched BOM that says nothing of it stands before a BOM of the repository", maven: "[test]",
			app: func(dep string) string {
				return edgeModule("s1", "app", edgeManaged(unaskedImport("far", "fnone"), unaskedImport("s1", "bom"))+edgeDeps(dep))
			},
			// With its version written the fetched BOM is not known to it;
			// with none, the BOM was asked for the version and says nothing.
			wantType: model.ScopeRuntime, marked: true, wantTypeNoVersion: model.ScopeTest, markedNoVersion: true},
		{name: "the parent is a fetched pom that manages it at test", maven: "[test]",
			app:      func(dep string) string { return fetchedChild("fpar-test", edgeDeps(dep)) },
			wantType: model.ScopeRuntime, marked: false, wantTypeNoVersion: model.ScopeRuntime, markedNoVersion: false},
		{name: "the parent is a fetched pom that manages it at system", maven: "[system]",
			app:      func(dep string) string { return fetchedChild("fpar-sys", edgeDeps(dep)) },
			wantType: model.ScopeRuntime, marked: false, wantTypeNoVersion: model.ScopeRuntime, markedNoVersion: false},
		{name: "the fetched parent says nothing of it, and the module imports a BOM of the repository", maven: "[test]",
			app: func(dep string) string {
				return fetchedChild("fpar-none", edgeManaged(unaskedImport("s1", "bom"))+edgeDeps(dep))
			},
			wantType: model.ScopeTest, marked: true, wantTypeNoVersion: model.ScopeTest, markedNoVersion: true},
		{name: "the only entry is in a fetched BOM the module imports", maven: "[test]",
			app: func(dep string) string {
				return edgeModule("s1", "app", edgeManaged(unaskedImport("far", "fbom"))+edgeDeps(dep))
			},
			wantType: model.ScopeRuntime, marked: true, wantTypeNoVersion: model.ScopeRuntime, markedNoVersion: false},
	} {
		for _, written := range []bool{true, false} {
			dep, wantType, marked, what := lib(scopeV), c.wantType, c.marked, "the dependency writes its version"
			if !written {
				dep, wantType, marked, what = lib(""), c.wantTypeNoVersion, c.markedNoVersion, "the dependency writes no version"
			}
			t.Run(c.name+", "+what, func(t *testing.T) {
				root := writeTree(t, map[string]string{
					"pom.xml":     edgeRoot("s1", []string{"lib", "bom", "app"}, ""),
					"lib/pom.xml": edgeModule("s1", "lib", ""),
					"bom/pom.xml": cloneBOM,
					"app/pom.xml": c.app(dep),
				})
				w := NewWalk(root, nil)
				w.SetPomSource(&fakePoms{poms: poms})
				var row *model.LibyearDep
				for _, d := range w.Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
					if d.Name == "s1:lib" && !d.ManagedEntry {
						row = &d
					}
				}
				if row == nil || row.Version != "1.0" || row.VersionReason != "" {
					t.Fatalf("app's row for lib is %+v; want it at 1.0 (Maven: s1:lib:jar:1.0 %s)", row, c.maven)
				}
				if row.Type != wantType {
					t.Errorf("scope %q, want %q (Maven: %s)", row.Type, wantType, c.maven)
				}
				if got := row.BuiltByTheRepository(); got != marked {
					t.Errorf("taken for a module of the build = %v (ReactorVersion %q), want %v (Maven: %s)", got, row.ReactorVersion, marked, c.maven)
				}
				literalCompare(t, root, []string{"app/pom.xml", "bom/pom.xml", "lib/pom.xml", "pom.xml"}, &fakePoms{poms: poms}, c.name)
			})
		}
	}
}

// A BOM of the clone whose own parent is not at the place it names needs a
// repository to be read (its parent is asked for there first), so a
// question for a scope does not follow it: the scope it would give is not
// known. The same BOM with its parent in the clone, at its place, is
// followed. (Maven 3.10.3: with the BOM's parent at its place,
// "s1:lib:jar:1.0 [test]"; with it elsewhere Maven asks its repositories
// for the parent, finds none and refuses the build, "Non-resolvable import
// POM", so the tool has no answer there.)
func TestAScopeQuestionFollowsABOMOfTheCloneOnlyWhenItsParentsAreAtTheirPlaces(t *testing.T) {
	entry := edgeManaged(edgeDep("s1", "lib", scopeV+"<scope>test</scope>"))
	for _, c := range []struct {
		name, relativePath, wantType string
	}{
		{"the BOM's parent is at the place it names", "<relativePath>../bompar</relativePath>", model.ScopeTest},
		{"the BOM names no place for its parent", "<relativePath/>", model.ScopeRuntime},
		{"the BOM's parent is not at the default place", "", model.ScopeRuntime},
		// A parent file that is there and is no pom ends the chain where it
		// is, and nothing is asked for it: the BOM's own entry is read.
		{"the BOM's parent is at its place and cannot be read", "<relativePath>../broken</relativePath>", model.ScopeTest},
		// Parents that go round: followed as far as a chain is, and no
		// further; nothing is asked.
		{"the BOM's parents go round", "<relativePath>../round</relativePath>", model.ScopeTest},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":        edgeRoot("s1", []string{"lib", "bompar", "bom", "app"}, ""),
				"lib/pom.xml":    edgeModule("s1", "lib", ""),
				"bompar/pom.xml": edgeAlone("s1", "bompar", edgePom),
				"broken/pom.xml": "<project><groupId>s1</groupId><artifactId>bompar",
				"round/pom.xml": unaskedHead + `<parent><groupId>s1</groupId><artifactId>bompar</artifactId><version>1.0</version><relativePath>../round2</relativePath></parent>
<groupId>s1</groupId><artifactId>bompar</artifactId><version>1.0</version>` + edgePom + `</project>`,
				"round2/pom.xml": unaskedHead + `<parent><groupId>s1</groupId><artifactId>bompar</artifactId><version>1.0</version><relativePath>../round</relativePath></parent>
<groupId>s1</groupId><artifactId>bompar</artifactId><version>1.0</version>` + edgePom + `</project>`,
				"bom/pom.xml": unaskedHead + `<parent><groupId>s1</groupId><artifactId>bompar</artifactId><version>1.0</version>` + c.relativePath + `</parent>
<artifactId>bom</artifactId>` + edgePom + entry + `</project>`,
				"app/pom.xml": edgeModule("s1", "app", edgeManaged(unaskedImport("s1", "bom"))+edgeDeps(edgeDep("s1", "lib", scopeV))),
			})
			src := &fakePoms{}
			w := NewWalk(root, nil)
			w.SetPomSource(src)
			var row *model.LibyearDep
			for _, d := range w.Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
				if d.Name == "s1:lib" && !d.ManagedEntry {
					row = &d
				}
			}
			if row == nil || row.Version != "1.0" {
				t.Fatalf("app's row for lib is %+v (the fixture moved)", row)
			}
			if len(src.asked) != 0 {
				t.Errorf("asked %v for a scope", src.asked)
			}
			if row.Type != c.wantType {
				t.Errorf("scope %q, want %q", row.Type, c.wantType)
			}
			// Whether the BOM is read from files alone is worked out once
			// and kept: finding a parent at its place looks at the disk.
			bom := w.pom.model(filepath.Join(root, "bom", "pom.xml"))
			if answer, kept := w.pom.filesAlone[bom]; !kept || answer != (c.wantType == model.ScopeTest) || len(w.pom.filesAlone) != 1 {
				t.Errorf("what is kept of the BOM: %v (kept %v), of %d poms; want %v kept for the one BOM", answer, kept, len(w.pom.filesAlone), c.wantType == model.ScopeTest)
			}
		})
	}
}

// A question for a scope that does not follow an import leaves it as it
// was for the questions that ask: nothing is remembered of it. Here the
// dependency on lib writes its version and is read first, under an import
// of a BOM that is on a repository and that manages the dependency read
// after it, which writes no version. That one still has its version, from
// the BOM, asked for once.
func TestAScopeQuestionLeavesAnImportForTheQuestionsThatAsk(t *testing.T) {
	poms := map[string]*RemotePom{"far:fbom:1.0": unaskedPom(t, "fbom", edgeManaged(edgeDep("g", "managed", "<version>7.7</version>")))}
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, ""),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeManaged(unaskedImport("far", "fbom"))+
			edgeDeps(edgeDep("s1", "lib", scopeV), edgeDep("g", "managed", ""))),
	})
	src := &fakePoms{poms: poms}
	w := NewWalk(root, nil)
	w.SetPomSource(src)
	rows := map[string]model.LibyearDep{}
	for _, d := range w.Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
		if !d.ManagedEntry {
			rows[d.Name] = d
		}
	}
	if m := rows["g:managed"]; m.Version != "7.7" || m.VersionSource != SourceManaged || m.VersionReason != "" {
		t.Errorf("g:managed is %+v; want 7.7 from the fetched BOM, which the question for lib's scope did not follow", m)
	}
	if !reflect.DeepEqual(src.asked, []string{"far:fbom:1.0"}) {
		t.Errorf("asked %v; want the BOM asked once, for the version", src.asked)
	}
	if lib := rows["s1:lib"]; lib.Version != "1.0" || lib.Type != model.ScopeRuntime || !lib.BuiltByTheRepository() {
		t.Errorf("s1:lib is %+v; want 1.0 at the scope it writes, taken for a module of the build", lib)
	}
}

// A question for a scope is over at the first import it cannot follow:
// nothing behind a pom that is not known gives a scope, and nothing is
// remembered of the import for the next dependency (that is for the
// questions that ask). So a pom whose dependencies all write their
// versions, under imports that no pom of the clone has, looks at one
// import for each dependency, and not at every import for every
// dependency. Counted in steps, which no clock moves: 2,000 dependencies
// under 2,000 such imports.
func TestAScopeQuestionEndsAtTheFirstImportItCannotFollow(t *testing.T) {
	const k = 2000
	var imports, deps strings.Builder
	for i := 0; i < k; i++ {
		imports.WriteString(unaskedImport("far", fmt.Sprintf("gone%d", i)))
		fmt.Fprintf(&deps, "<dependency><groupId>g</groupId><artifactId>d%d</artifactId><version>1</version></dependency>", i)
	}
	root := writeTree(t, map[string]string{
		"pom.xml": edgeAlone("s1", "app", edgeManaged(imports.String())+"<dependencies>"+deps.String()+"</dependencies>"),
	})
	w := NewWalk(root, nil)
	d := w.Read(filepath.Join(root, "pom.xml"), Options{})
	rows := 0
	for _, dep := range d.Deps {
		if !dep.ManagedEntry {
			rows++
			if dep.Version != "1" || dep.Type != model.ScopeRuntime {
				t.Fatalf("row %+v; want version 1 at the scope it writes", dep)
			}
		}
	}
	if rows != k {
		t.Fatalf("%d dependency rows, want %d", rows, k)
	}
	// One import looked at for each dependency, and room to spare; every
	// import for every dependency would be four million.
	if steps := w.pom.importSteps; steps < k || steps > 4*k {
		t.Errorf("%d imports looked at for %d dependencies under %d imports no pom has; want one a dependency (at most four)", steps, k, k)
	}
}
