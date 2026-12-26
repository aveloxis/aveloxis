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

// The reactor mark at its edges: rows of a profile that is off, a BOM import
// under a project list, a root that another directory's command line names,
// and a pom past the bound of build contexts. Each expectation that is
// Maven's own answer (Maven 3.10.3, offline, a private local repository
// holding none of the build's artifacts) says so in the comment of its test.

const edgeHead = `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>`

// edgeRoot is an aggregator g:root:1.0 of the modules given, with extra
// inside it.
func edgeRoot(g string, modules []string, extra string) string {
	list := ""
	for _, m := range modules {
		list += "<module>" + m + "</module>"
	}
	return edgeHead + `<groupId>` + g + `</groupId><artifactId>root</artifactId><version>1.0</version><packaging>pom</packaging>
<modules>` + list + `</modules>` + extra + `</project>`
}

// edgeModule is the module g:artifact:1.0 whose parent is the root.
func edgeModule(g, artifact, body string) string {
	return edgeHead + `<parent><groupId>` + g + `</groupId><artifactId>root</artifactId><version>1.0</version></parent>
<artifactId>` + artifact + `</artifactId>` + body + `</project>`
}

// edgeAlone is the module g:artifact:1.0 with no parent, so that a pom of
// the build may import it without a cycle.
func edgeAlone(g, artifact, body string) string {
	return edgeHead + `<groupId>` + g + `</groupId><artifactId>` + artifact + `</artifactId><version>1.0</version>` + body + `</project>`
}

func edgeDep(g, artifact, inner string) string {
	return `<dependency><groupId>` + g + `</groupId><artifactId>` + artifact + `</artifactId>` + inner + `</dependency>`
}

func edgeDeps(deps ...string) string {
	out := "<dependencies>"
	for _, d := range deps {
		out += d
	}
	return out + "</dependencies>"
}

func edgeManaged(deps ...string) string {
	return "<dependencyManagement>" + edgeDeps(deps...) + "</dependencyManagement>"
}

const (
	edgePom    = "<packaging>pom</packaging>"
	edgeV      = "<version>1.0</version>"
	edgeImport = "<version>1.0</version><type>pom</type><scope>import</scope>"
)

// A row inside a profile that is off is inventoried as declared, and it is
// marked as if the profile were on: the mark says what Maven does with the
// declaration in a build that has it. Maven, on this tree:
//   - `mvn -o compile` (the profile off): BUILD SUCCESS; app has no
//     dependency at all (the debug log's tree is "p4:app:jar:1.0" alone),
//     and appbom imports nothing;
//   - `mvn -o compile -Pp`: BUILD SUCCESS; the tree is "p4:app:jar:1.0 \-
//     p4:lib:jar:1.0 [compile]", lib and the imported pomlib taken from the
//     build;
//   - the controls, with -Pp: lib at 0.9 fails "Could not resolve
//     dependencies ... p4:lib:jar:0.9 (compile)", and an import of a module
//     that is not there fails "Non-resolvable import POM"; with the profile
//     off both build.
//
// So a plain-jar row and a BOM import of an off profile are marked where
// the same declaration outside a profile would be, and not otherwise.
func TestARowOfAProfileThatIsOffIsMarkedAsIfItWereOn(t *testing.T) {
	profile := func(body string) string {
		return "<profiles><profile><id>p</id>" + body + "</profile></profiles>"
	}
	root := writeTree(t, map[string]string{
		"pom.xml":        edgeRoot("p4", []string{"lib", "pomlib", "app", "appbom", "appgone", "appbomgone"}, ""),
		"lib/pom.xml":    edgeModule("p4", "lib", ""),
		"pomlib/pom.xml": edgeAlone("p4", "pomlib", edgePom),
		"app/pom.xml":    edgeModule("p4", "app", profile(edgeDeps(edgeDep("p4", "lib", edgeV)))),
		"appbom/pom.xml": edgeModule("p4", "appbom", profile(edgeManaged(edgeDep("p4", "pomlib", edgeImport)))),
		// The controls: another version of the module, and an import of a
		// module that is not there.
		"appgone/pom.xml":    edgeModule("p4", "appgone", profile(edgeDeps(edgeDep("p4", "lib", "<version>0.9</version>")))),
		"appbomgone/pom.xml": edgeModule("p4", "appbomgone", profile(edgeManaged(edgeDep("p4", "nosuch", edgeImport)))),
	})
	lib := rowOf(t, reactorRows(t, root, "app/pom.xml"), "p4:lib")
	if lib.Version != "1.0" || lib.ManagedEntry {
		t.Fatalf("the profile's dependency is the row %+v (the fixture moved)", lib)
	}
	if lib.ReactorVersion != "1.0" {
		t.Errorf("a plain-jar row of a profile that is off: ReactorVersion %q, want 1.0 (Maven takes it from the build with the profile on)", lib.ReactorVersion)
	}
	bom := rowOf(t, reactorRows(t, root, "appbom/pom.xml"), "p4:pomlib")
	if !bom.BOMImport || bom.Version != "1.0" {
		t.Fatalf("the profile's import is the row %+v (the fixture moved)", bom)
	}
	if bom.ReactorVersion != "1.0" {
		t.Errorf("a BOM import of a profile that is off: ReactorVersion %q, want 1.0 (Maven imports it from the build with the profile on)", bom.ReactorVersion)
	}
	if gone := rowOf(t, reactorRows(t, root, "appgone/pom.xml"), "p4:lib"); gone.Version != "0.9" || gone.ReactorVersion != "" {
		t.Errorf("lib at 0.9 is no module of the build: %+v", gone)
	}
	if gone := rowOf(t, reactorRows(t, root, "appbomgone/pom.xml"), "p4:nosuch"); !gone.BOMImport || gone.ReactorVersion != "" {
		t.Errorf("an import of a module that is not there: %+v", gone)
	}
}

// A BOM import is resolved while Maven reads the poms of the build, before
// a project list or a resume point leaves any project out, so -pl and -rf
// do not keep it from the build; a dependency is resolved when its project
// is built, from the projects that are left. Maven, on the tree of this
// test (root lists lib, pomlib, app and app2; app2 imports pomlib; app asks
// for pomlib's pom as a dependency; the root's maven.config as given),
// `mvn -o compile`:
//   - no maven.config: BUILD SUCCESS, all five projects;
//   - `-pl app2`: BUILD SUCCESS (app2 alone; pomlib imported from the build);
//   - `-rf :app2`: BUILD SUCCESS, the same;
//   - `-pl app`: "Could not resolve dependencies ... p2:pomlib:pom:1.0
//     (compile)": the dependency is not served by a project left out;
//   - `-pl app2` with app2, or a module that -pl leaves out, importing a
//     module that is not there: "Non-resolvable import POM" (the control:
//     the import is looked for in the build, and every pom's is);
//   - `-N`, the root importing its module pomlib: "Non-resolvable import
//     POM ... p2:pomlib:pom:1.0", and the same with `-pl . -N`; without -N
//     that root builds: Maven reads no module's pom under -N;
//   - `-f app2/pom.xml`: "Non-resolvable import POM": the build is app2's.
func TestABOMImportIsTakenFromTheBuildUnderAProjectListOrAResumePoint(t *testing.T) {
	tree := func(config, rootExtra, app2 string) map[string]string {
		files := map[string]string{
			"pom.xml":        edgeRoot("p2", []string{"lib", "pomlib", "app", "app2"}, rootExtra),
			"lib/pom.xml":    edgeModule("p2", "lib", ""),
			"pomlib/pom.xml": edgeAlone("p2", "pomlib", edgePom),
			"app/pom.xml":    edgeModule("p2", "app", edgeDeps(edgeDep("p2", "pomlib", "<version>1.0</version><type>pom</type>"))),
			"app2/pom.xml":   edgeModule("p2", "app2", edgeManaged(edgeDep("p2", app2, edgeImport))),
		}
		if config != "" {
			files[".mvn/maven.config"] = config
		}
		return files
	}
	rootImports := edgeManaged(edgeDep("p2", "pomlib", edgeImport))
	for _, c := range []struct {
		name, config, rootExtra string
		// The rows read: the import (of app2, or of the root when it has
		// one) and app's dependency on pomlib's pom.
		importMarked, dependencyMarked bool
	}{
		{"no maven.config", "", "", true, true},
		{"-pl", "-pl\napp2\n", "", true, false},
		{"--projects=", "--projects=app2\n", "", true, false},
		{"-rf", "-rf\n:app2\n", "", true, false},
		{"--resume-from=", "--resume-from=:app2\n", "", true, false},
		{"-pl and -am", "-pl\napp2\n-am\n", "", true, false},
		{"-N", "-N\n", rootImports, false, false},
		{"--non-recursive", "--non-recursive\n", rootImports, false, false},
		{"-pl and -N", "-pl\n.\n-N\n", rootImports, false, false},
		{"-N and -pl", "-N\n-pl\n.\n", rootImports, false, false},
		{"-rf and --non-recursive", "-rf\n:root\n--non-recursive\n", rootImports, false, false},
		{"the root imports, no maven.config", "", rootImports, true, true},
		{"-f", "-f\napp2/pom.xml\n", "", false, false},
		// Maven builds this one (-f names the root pom itself, and app2
		// imports pomlib from the build): the reader does not model -f, and
		// gives the less specific label.
		{"-pl and -f", "-pl\napp2\n-f\npom.xml\n", "", false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, tree(c.config, c.rootExtra, "pomlib"))
			importer := "app2/pom.xml"
			if c.rootExtra != "" {
				importer = "pom.xml"
			}
			imp := rowOf(t, reactorRows(t, root, importer), "p2:pomlib")
			if !imp.BOMImport || imp.Version != "1.0" {
				t.Fatalf("%s: the import is the row %+v (the fixture moved)", importer, imp)
			}
			if got := imp.BuiltByTheRepository(); got != c.importMarked {
				t.Errorf("the BOM import of %s: marked = %v (ReactorVersion %q), want %v", importer, got, imp.ReactorVersion, c.importMarked)
			}
			dep := rowOf(t, reactorRows(t, root, "app/pom.xml"), "p2:pomlib")
			if dep.BOMImport || dep.ManagedEntry || dep.Version != "1.0" {
				t.Fatalf("app's dependency is the row %+v (the fixture moved)", dep)
			}
			if got := dep.BuiltByTheRepository(); got != c.dependencyMarked {
				t.Errorf("app's dependency on pomlib's pom: marked = %v (ReactorVersion %q), want %v", got, dep.ReactorVersion, c.dependencyMarked)
			}
		})
	}
	// An import of a module that is not there is no module's, whatever the
	// command line.
	root := writeTree(t, tree("-pl\napp2\n", "", "nosuch"))
	if gone := rowOf(t, reactorRows(t, root, "app2/pom.xml"), "p2:nosuch"); !gone.BOMImport || gone.ReactorVersion != "" {
		t.Errorf("an import of a module that is not there, under -pl: %+v", gone)
	}
}

// A dependencyManagement entry that is no import is a version for a
// dependency, which is resolved when its project is built: under a project
// list it keeps the rule of a dependency (nothing marked).
func TestAManagedEntryThatIsNoImportKeepsTheNarrowedRule(t *testing.T) {
	root := writeTree(t, map[string]string{
		".mvn/maven.config": "-pl\napp\n",
		"pom.xml":           edgeRoot("p2", []string{"lib", "app"}, edgeManaged(edgeDep("p2", "lib", edgeV))),
		"lib/pom.xml":       edgeModule("p2", "lib", ""),
		"app/pom.xml":       edgeModule("p2", "app", edgeDeps(edgeDep("p2", "lib", ""))),
	})
	entry := rowOf(t, reactorRows(t, root, "pom.xml"), "p2:lib")
	if !entry.ManagedEntry || entry.BOMImport || entry.Version != "1.0" {
		t.Fatalf("the root's entry is the row %+v (the fixture moved)", entry)
	}
	if entry.ReactorVersion != "" {
		t.Errorf("a managed entry that is no import was marked %q under -pl", entry.ReactorVersion)
	}
}

// A root pom that the maven.config of ANOTHER directory names with -f is
// built from there, and the build that is read for it is that one
// (buildOfRoot). Which reactor a build started with -f holds is not
// modelled, so such a root marks nothing, as a root whose own maven.config
// names a file does. Maven started in tools/ with `-f ../pom.xml` builds
// the root's whole reactor and takes a from it; the reader gives the less
// specific label there.
func TestARootAnotherDirectoryNamesWithFMarksNothing(t *testing.T) {
	files := map[string]string{
		"pom.xml":   reactorParent,
		"a/pom.xml": reactorModuleA,
		"b/pom.xml": reactorModuleB("1.0-SNAPSHOT"),
	}
	// Control: no directory names the root.
	if a := rowOf(t, reactorRows(t, writeTree(t, files), "b/pom.xml"), reactorA); a.ReactorVersion != "1.0-SNAPSHOT" {
		t.Fatalf("control: ReactorVersion %q, want 1.0-SNAPSHOT (the fixture moved)", a.ReactorVersion)
	}
	for _, config := range []string{"-f\n../pom.xml\n", "--file=../pom.xml\n", "-f\n..\n"} {
		files["tools/.mvn/maven.config"] = config
		a := rowOf(t, reactorRows(t, writeTree(t, files), "b/pom.xml"), reactorA)
		if a.Version != "1.0-SNAPSHOT" {
			t.Fatalf("%q: version %q (the fixture moved)", config, a.Version)
		}
		if a.ReactorVersion != "" {
			t.Errorf("%q in tools/.mvn names the root, and its module's row was marked %q", config, a.ReactorVersion)
		}
	}
}

// Past the bound of build contexts (readsByRoot: mvnImportContexts of them
// in one walk) a pom that several builds build is read once, in the context
// merged from theirs, and no reading by root is folded. A kind every build
// decides alike by a different route (the command line in most, the pom's
// own property in one) is a kind the merged context cannot decide, so the
// row is not marked there, where Maven takes it from the reactor in each
// build: the cost of the bound, which keeps what is held and what is read
// of imported poms from growing with the builds. Under the bound the same
// tree is read by root, and the row is marked. No code decides this case
// alone; the test says where the line is, so that moving it is seen.
func TestPastTheContextBoundAKindDecidedByDifferentRoutesIsNotMarked(t *testing.T) {
	tree := func(tops int) map[string]string {
		files := map[string]string{
			// The root sets no k on its command line: b's own property does.
			"pom.xml":   reactorParent,
			"a/pom.xml": reactorModuleA,
			"b/pom.xml": reactorModuleBDeclaring("<type>${k}</type>", "<k>jar</k>"),
		}
		for i := 0; i < tops; i++ {
			dir := fmt.Sprintf("top%03d", i)
			files[dir+"/pom.xml"] = strings.Replace(strings.Replace(reactorParent, "<modules><module>a</module><module>b</module></modules>",
				"<modules><module>../a</module><module>../b</module></modules>", 1),
				"<artifactId>parent</artifactId>", "<artifactId>"+dir+"</artifactId>", 1)
			// Each top is a context of its own, and each sets k itself.
			files[dir+"/.mvn/maven.config"] = fmt.Sprintf("-Dk=jar\n-Dn=%d\n", i)
		}
		return files
	}
	for _, c := range []struct {
		tops   int
		byRoot bool
		marked bool
	}{
		{2, true, true},
		{mvnImportContexts, false, false},
	} {
		root := writeTree(t, tree(c.tops))
		w := NewWalk(root, nil)
		var a *model.LibyearDep
		for _, d := range w.Read(filepath.Join(root, "b", "pom.xml"), Options{}).Deps {
			if d.Name == reactorA {
				a = &d
			}
		}
		if a == nil {
			t.Fatalf("%d tops: no row for a (the fixture moved)", c.tops)
		}
		if got := w.pom.readsByRoot(); got != c.byRoot {
			t.Fatalf("%d tops: read by root = %v, want %v (the bound moved: say so in docs/architecture/analysis.md)", c.tops, got, c.byRoot)
		}
		if a.Version != "1.0-SNAPSHOT" {
			t.Errorf("%d tops: version %q (reason %q); every build gives 1.0-SNAPSHOT", c.tops, a.Version, a.VersionReason)
		}
		if got := a.BuiltByTheRepository(); got != c.marked {
			t.Errorf("%d tops: marked = %v (ReactorVersion %q), want %v", c.tops, got, a.ReactorVersion, c.marked)
		}
	}
}

// One pom under a project list holds both a BOM import of a module and a
// dependency on that module's pom: the import is taken from the build and
// the dependency is not, whichever is written first (the answer for one is
// not kept for the other).
func TestAnImportAndADependencyOnOneModuleUnderAProjectListAreToldApart(t *testing.T) {
	imports := edgeManaged(edgeDep("p2", "pomlib", edgeImport))
	depends := edgeDeps(edgeDep("p2", "pomlib", "<version>1.0</version><type>pom</type>"))
	for _, body := range []string{imports + depends, depends + imports} {
		root := writeTree(t, map[string]string{
			".mvn/maven.config": "-pl\napp\n",
			"pom.xml":           edgeRoot("p2", []string{"pomlib", "app"}, ""),
			"pomlib/pom.xml":    edgeAlone("p2", "pomlib", edgePom),
			"app/pom.xml":       edgeModule("p2", "app", body),
		})
		var imp, dep *model.LibyearDep
		for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
			switch {
			case d.Name != "p2:pomlib":
			case d.BOMImport:
				imp = &d
			default:
				dep = &d
			}
		}
		if imp == nil || dep == nil || imp.Version != "1.0" || dep.Version != "1.0" {
			t.Fatalf("the import and the dependency are the rows %+v and %+v (the fixture moved)", imp, dep)
		}
		if !imp.BuiltByTheRepository() {
			t.Errorf("the BOM import is not marked (ReactorVersion %q)", imp.ReactorVersion)
		}
		if dep.BuiltByTheRepository() {
			t.Errorf("the dependency is marked (ReactorVersion %q): -pl leaves pomlib out of the projects built", dep.ReactorVersion)
		}
	}
}
