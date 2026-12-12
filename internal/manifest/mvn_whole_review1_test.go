// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The whole-program review's first round of the Maven reader (M-1 to M-5,
// M-I1). Each answer is Maven 3.10.0's, as the build-tool harness saw it
// over the same tree (build_tools_maven_test.go holds the trees Maven can
// be run over: mavenWholeReviewCases), or the reader's documented
// withholding where Maven's answer is the building machine's.

// wr1Excluding is a dependency of g:<artifact> at version, its exclusion of
// x:y written BEFORE its coordinates.
func wr1Excluding(artifact, version string) string {
	s := "<dependency><exclusions><exclusion><groupId>x</groupId><artifactId>y</artifactId></exclusion></exclusions>" +
		"<groupId>g</groupId><artifactId>" + artifact + "</artifactId>"
	if version != "" {
		s += "<version>" + version + "</version>"
	}
	return s + "</dependency>"
}

// M-4 (SR-6): a dependency whose <exclusions> come before its coordinates is
// the dependency's own package, never the excluded one (probes W1 to W4).
func TestWholeReviewExclusionsBeforeTheCoordinatesAreNotTheDependency(t *testing.T) {
	r29Check(t, []r29Case{
		{"W1 a declaration", map[string]string{
			"pom.xml":     hRoot("root", hModules("app")),
			"app/pom.xml": hChild("root", "", "app", hDeps(wr1Excluding("m", "1.0"))),
		}, "app/pom.xml", "g:m=1.0|"},
		{"W2 a default profile's declaration", map[string]string{
			"pom.xml":     hRoot("root", hModules("app")),
			"app/pom.xml": hChild("root", "", "app", hProfiles(hProfile("d", hByDefault, hDeps(wr1Excluding("m", "1.0"))))),
		}, "app/pom.xml", "g:m=1.0|"},
		{"W3 a declaration the parent manages", map[string]string{
			"pom.xml": hRoot("root", hModules("app"), hManaged(r4dep("g", "m", "1.0"))),
			"app/pom.xml": hChild("root", "", "app", hDeps("<dependency><exclusions><exclusion><groupId>x</groupId><artifactId>y</artifactId></exclusion></exclusions>"+
				"<groupId>g</groupId><artifactId>m</artifactId><type>jar</type></dependency>")),
		}, "app/pom.xml", "g:m=1.0|"},
		{"W4 a tag with white space before its >", map[string]string{
			"pom.xml":     hRoot("root", hModules("app")),
			"app/pom.xml": hChild("root", "", "app", hDeps("<dependency><groupId >g</groupId><artifactId>m</artifactId><version>1.0</version></dependency>")),
		}, "app/pom.xml", "g:m=1.0|"},
	})
}

// M-4's sweep: every place a <dependency> is a row (an entry of
// dependencyManagement, a plugin's own dependency, a profile's, the pom's),
// read in a tree and alone (ParsePomXMLVersions), names the dependency's
// own package.
func TestWholeReviewExclusionsBeforeTheCoordinatesAtEverySite(t *testing.T) {
	pom := hPom(hID("app"),
		hManaged(wr1Excluding("managed", "1.0")),
		hDeps(wr1Excluding("declared", "4.0")),
		"<build><plugins><plugin><groupId>p</groupId><artifactId>plug</artifactId><version>1</version><dependencies>"+
			wr1Excluding("tool", "2.0")+"</dependencies></plugin></plugins></build>",
		hProfiles(hProfile("p", hByPropertySet, hDeps(wr1Excluding("prof", "3.0")))))
	want := []string{"g:declared=4.0 managed=false scope=runtime", "g:managed=1.0 managed=true scope=runtime",
		"g:prof=3.0 managed=false scope=runtime", "g:tool=2.0 managed=false scope=build"}
	rows := func(deps []model.LibyearDep) []string {
		var out []string
		for _, d := range deps {
			out = append(out, fmt.Sprintf("%s=%s managed=%t scope=%s", d.Name, d.Version, d.ManagedEntry, d.Type))
		}
		sort.Strings(out)
		return out
	}
	root := writeTree(t, map[string]string{"pom.xml": pom})
	if got := rows(NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps); !reflect.DeepEqual(got, want) {
		t.Errorf("in a tree: %v; want %v", got, want)
	}
	if got := rows(ParsePomXMLVersions(pom)); !reflect.DeepEqual(got, want) {
		t.Errorf("alone: %v; want %v", got, want)
	}
}

// pomChildTexts reads the direct children only, whatever stands around
// them.
func TestPomChildTextsReadsTheDirectChildrenOnly(t *testing.T) {
	for _, c := range []struct {
		block string
		want  map[string]string
	}{
		{"<dependency><exclusions><exclusion><groupId>x</groupId></exclusion></exclusions><groupId>g</groupId></dependency>", map[string]string{"exclusions": "<exclusion><groupId>x</groupId></exclusion>", "groupId": "g"}},
		{"<dependency><groupId>a</groupId><groupId>b</groupId></dependency>", map[string]string{"groupId": "a"}},
		{"<dependency><version><version>1</version>2</version></dependency>", map[string]string{"version": "<version>1</version>2"}},
		{"<dependency><version/><version>2</version></dependency>", map[string]string{"version": ""}},
		{"<dependency><groupId a=\"1\">g</groupId><artifactId\n>m</artifactId ></dependency>", map[string]string{"groupId": "g", "artifactId": "m"}},
		{"<dependency><version><![CDATA[<groupId>no</groupId>]]></version></dependency>", map[string]string{"version": "<![CDATA[<groupId>no</groupId>]]>"}},
		{"<dependency><groupId>g</groupId><artifactId>m", map[string]string{"groupId": "g"}},
		{"<dependency><groupId>g</groupId><![CDATA[", map[string]string{"groupId": "g"}},
		{"<dependency><groupId", map[string]string{}},
	} {
		if got := pomChildTexts(c.block); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%q: %q; want %q", c.block, got, c.want)
		}
	}
}

// wr1Import is a managed entry of t:<artifact>:1 with the type and scope
// given.
func wr1Import(typ, scope, artifact string) string {
	return "<dependency><groupId>t</groupId><artifactId>" + artifact + "</artifactId><version>1</version><type>" + typ + "</type><scope>" + scope + "</scope></dependency>"
}

// wr1TwoBoms is the app importing first (as given), then t:bom2:1 plainly;
// bom manages g:m at 2.0 and bom2 at 3.0; the root sets props.
func wr1TwoBoms(first, props string) map[string]string {
	return map[string]string{
		"pom.xml":      hRoot("root", hModules("app", "bom", "bom2"), props),
		"app/pom.xml":  hChild("root", "", "app", hManaged(first, r4import("t", "bom2", "1")), hDeps(r4dep("g", "m", ""))),
		"bom/pom.xml":  hBom(hManaged(r4dep("g", "m", "2.0"))),
		"bom2/pom.xml": hPom("<groupId>t</groupId><artifactId>bom2</artifactId><version>1</version><packaging>pom</packaging>", hManaged(r4dep("g", "m", "3.0"))),
	}
}

// wr1ProfileTree is wr1TwoBoms whose app manages own first, which a
// profile active by default replaces with profile (the same group,
// artifact and type as written: the same merge key).
func wr1ProfileTree(own, profile string) map[string]string {
	files := wr1TwoBoms("", hProps("bt", "pom"))
	files["app/pom.xml"] = hChild("root", "", "app", hManaged(own, r4import("t", "bom2", "1")), hDeps(r4dep("g", "m", "")),
		hProfiles(hProfile("d", hByDefault, hManaged(profile))))
	return files
}

// wr1ProfileTreeAfter is wr1ProfileTree with the plain import first and the
// entry a profile (activated by activation) makes an import after it.
func wr1ProfileTreeAfter(activation string) map[string]string {
	files := wr1TwoBoms("", hProps("bt", "pom"))
	files["app/pom.xml"] = hChild("root", "", "app", hManaged(r4import("t", "bom2", "1"), wr1Import("${bt}", "compile", "bom")), hDeps(r4dep("g", "m", "")),
		hProfiles(hProfile("d", activation, hManaged(wr1Import("${bt}", "import", "bom")))))
	return files
}

// wr1ProfileTreeMachine is wr1ProfileTree with the profile's state the
// building machine's.
func wr1ProfileTreeMachine() map[string]string {
	files := wr1TwoBoms("", hProps("bt", "pom"))
	files["app/pom.xml"] = hChild("root", "", "app", hManaged(wr1Import("${bt}", "compile", "bom"), r4import("t", "bom2", "1")), hDeps(r4dep("g", "m", "")),
		hProfiles(hProfile("d", hByMachine, hManaged(wr1Import("${bt}", "import", "bom")))))
	return files
}

// M-1: whether an entry of dependencyManagement is a BOM import is decided
// on its type and scope as interpolated (probes O to O3 and the variants).
// Where that is not known, nothing after it is taken: never a later
// import's version where Maven may take this one's.
func TestWholeReviewAnImportIsDecidedOnTheInterpolatedTypeAndScope(t *testing.T) {
	r29Check(t, []r29Case{
		{"O the type a property that is pom, the only import", map[string]string{
			"pom.xml":     hRoot("root", hModules("app", "bom"), hProps("bt", "pom")),
			"app/pom.xml": hChild("root", "", "app", hManaged(wr1Import("${bt}", "import", "bom")), hDeps(r4dep("g", "m", ""))),
			"bom/pom.xml": hBom(hManaged(r4dep("g", "m", "2.0"))),
		}, "app/pom.xml", "g:m=2.0|"},
		{"O2 the type a property that is pom, then a plain import", wr1TwoBoms(wr1Import("${bt}", "import", "bom"), hProps("bt", "pom")), "app/pom.xml", "g:m=2.0|"},
		{"O3 the scope a property that is import, then a plain import", wr1TwoBoms(wr1Import("pom", "${sc}", "bom"), hProps("sc", "import")), "app/pom.xml", "g:m=2.0|"},
		{"O both properties, then a plain import", wr1TwoBoms(wr1Import("${bt}", "${sc}", "bom"), hProps("bt", "pom", "sc", "import")), "app/pom.xml", "g:m=2.0|"},
		{"O the type a property that is jar: no import", wr1TwoBoms(wr1Import("${bt}", "import", "bom"), hProps("bt", "jar")), "app/pom.xml", "g:m=3.0|"},
		{"O the scope a property that is compile: no import", wr1TwoBoms(wr1Import("pom", "${sc}", "bom"), hProps("sc", "compile")), "app/pom.xml", "g:m=3.0|"},
		{"O the type a property nothing sets: no import", wr1TwoBoms(wr1Import("${nothing}", "import", "bom"), ""), "app/pom.xml", "g:m=3.0|"},
		{"O the scope a property of the child, the entry the parent's", map[string]string{
			"pom.xml":      hRoot("root", hModules("app", "bom", "bom2"), hManaged(wr1Import("pom", "${sc}", "bom"), r4import("t", "bom2", "1"))),
			"app/pom.xml":  hChild("root", "", "app", hProps("sc", "import"), hDeps(r4dep("g", "m", ""))),
			"bom/pom.xml":  hBom(hManaged(r4dep("g", "m", "2.0"))),
			"bom2/pom.xml": hPom("<groupId>t</groupId><artifactId>bom2</artifactId><version>1</version><packaging>pom</packaging>", hManaged(r4dep("g", "m", "3.0"))),
		}, "app/pom.xml", "g:m=2.0|"},
		{"O the scope a property of an imported BOM", map[string]string{
			"pom.xml":     hRoot("root", hModules("app", "bom", "bom2", "bom3")),
			"app/pom.xml": hChild("root", "", "app", hManaged(r4import("t", "bom3", "1")), hDeps(r4dep("g", "m", ""))),
			"bom3/pom.xml": hPom("<groupId>t</groupId><artifactId>bom3</artifactId><version>1</version><packaging>pom</packaging>",
				hProps("sc", "import"), hManaged(wr1Import("pom", "${sc}", "bom"), r4import("t", "bom2", "1"))),
			"bom/pom.xml":  hBom(hManaged(r4dep("g", "m", "2.0"))),
			"bom2/pom.xml": hPom("<groupId>t</groupId><artifactId>bom2</artifactId><version>1</version><packaging>pom</packaging>", hManaged(r4dep("g", "m", "3.0"))),
		}, "app/pom.xml", "g:m=2.0|"},
		{"O an entry by a scope that is compile manages the pom it names", map[string]string{
			"pom.xml":     hRoot("root", hModules("app", "bom"), hProps("sc", "compile"), hManaged(wr1Import("pom", "${sc}", "bom"))),
			"app/pom.xml": hChild("root", "", "app", hDeps("<dependency><groupId>t</groupId><artifactId>bom</artifactId><type>pom</type></dependency>")),
			"bom/pom.xml": hBom(hManaged(r4dep("g", "m", "2.0"))),
		}, "app/pom.xml", "t:bom=1|"},
		{"O an import by a property type manages nothing itself", map[string]string{
			"pom.xml":     hRoot("root", hModules("app", "bom"), hProps("bt", "pom"), hManaged(wr1Import("${bt}", "import", "bom"))),
			"app/pom.xml": hChild("root", "", "app", hDeps("<dependency><groupId>t</groupId><artifactId>bom</artifactId><type>pom</type></dependency>")),
			"bom/pom.xml": hBom(hManaged(r4dep("g", "m", "2.0"))),
		}, "app/pom.xml", "t:bom=|"},
		{"O a default profile makes an entry an import by its scope", wr1ProfileTree(wr1Import("${bt}", "compile", "bom"), wr1Import("${bt}", "import", "bom")), "app/pom.xml", "g:m=2.0|"},
		{"O a default profile makes an import an entry by its scope", wr1ProfileTree(wr1Import("${bt}", "import", "bom"), wr1Import("${bt}", "compile", "bom")), "app/pom.xml", "g:m=3.0|"},
		{"O a default profile makes a later entry an import by its scope", wr1ProfileTreeAfter(hByDefault), "app/pom.xml", "g:m=3.0|"},
		// Not Maven's: a profile whose state is the building machine's may
		// make an entry an import, and what comes after it is withheld.
		{"O a machine's profile may make an entry an import", wr1ProfileTreeMachine(), "app/pom.xml", "g:m=|" + model.VersionReasonProfileNotDetermined},
		// Not Maven's: the scope is the building machine's (an environment
		// variable), so whether bom is imported is not known, and bom2's
		// 3.0 after it is not the answer.
		{"O the scope the machine's, then a plain import", wr1TwoBoms(wr1Import("pom", "${env.AVELOXIS_SCOPE}", "bom"), ""), "app/pom.xml", "g:m=|" + model.VersionReasonValueNotRead},
	})
}

// M-1: the row of such an entry is marked a BOM import by its interpolated
// type and scope, and a row's scope is the one its scope interpolates to.
func TestWholeReviewARowsScopeAndImportAreInterpolated(t *testing.T) {
	files := map[string]string{
		"pom.xml": hRoot("app", hProps("bt", "pom", "s", "test"),
			hManaged(wr1Import("${bt}", "import", "bom"), wr1Import("${bt}", "compile", "other")),
			hDeps("<dependency><groupId>g</groupId><artifactId>m</artifactId><version>1</version><scope>${s}</scope></dependency>")),
		"bom/pom.xml": hBom(hManaged(r4dep("g", "z", "2.0"))),
	}
	root := writeTree(t, files)
	var got []string
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		got = append(got, fmt.Sprintf("%s managed=%t import=%t scope=%s", d.Name, d.ManagedEntry, d.BOMImport, d.Type))
	}
	sort.Strings(got)
	want := []string{"g:m managed=false import=false scope=" + model.ScopeTest, "t:bom managed=true import=true scope=runtime", "t:other managed=true import=false scope=runtime"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("rows %v; want %v", got, want)
	}
}

// wr1RootTree is hManagedTree with the root's properties given whole.
func wr1RootTree(props string, rootExtra ...string) map[string]string {
	return map[string]string{
		"pom.xml":     hRoot("root", append([]string{hModules("app"), props, hManaged(r4dep("g", "m", "${lib.version}"))}, rootExtra...)...),
		"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
	}
}

// M-2: ${project.rootDirectory} in a <file> activation is the nearest
// directory from the pom being built upwards with a .mvn directory, else
// the directory the build is started in (probes T1 to T4, S4, X1 to X9).
func TestWholeReviewProjectRootDirectoryInAFileActivation(t *testing.T) {
	root := "${project.rootDirectory}/rootmarker"
	r29Check(t, []r29Case{
		{"T1 no .mvn, the marker at the root", hWith(hFileProfile("exists", root), "rootmarker", "x"), "app/pom.xml", "g:m=9.9.9|"},
		{"T2 a .mvn at the root, the marker at the root", hWith(hFileProfile("exists", root), "rootmarker", "x", ".mvn/keep", ""), "app/pom.xml", "g:m=9.9.9|"},
		{"T3 a .mvn in the module, the marker at the root", hWith(hFileProfile("exists", root), "rootmarker", "x", "app/.mvn/keep", ""), "app/pom.xml", "g:m=1.2.3|"},
		{"T3b a .mvn in the module, the marker in the module", hWith(hFileProfile("exists", root), "app/rootmarker", "x", "app/.mvn/keep", ""), "app/pom.xml", "g:m=9.9.9|"},
		{"T4 no .mvn, the marker in the module only", hWith(hFileProfile("exists", root), "app/rootmarker", "x"), "app/pom.xml", "g:m=1.2.3|"},
		{"S4 the root's pom.xml", hFileProfile("exists", "${project.rootDirectory}/pom.xml"), "app/pom.xml", "g:m=9.9.9|"},
		{"X1 through a property of the pom", hWith(wr1RootTree(hProps("lib.version", "1.2.3", "rd", "${project.rootDirectory}"),
			hProfiles(hProfile("f", hFile("exists", "${rd}/rootmarker"), hNineSet))), "rootmarker", "x"), "app/pom.xml", "g:m=9.9.9|"},
		{"X2 missing, the file there", hWith(hFileProfile("missing", root), "rootmarker", "x"), "app/pom.xml", "g:m=1.2.3|"},
		{"X4 in the middle of the path: as written", hWith(hFileProfile("exists", "x"+root), "rootmarker", "x"), "app/pom.xml", "g:m=1.2.3|"},
		{"X6 a file named .mvn in the module is no .mvn", hWith(hFileProfile("exists", root), "rootmarker", "x", "app/.mvn", "f"), "app/pom.xml", "g:m=9.9.9|"},
		{"X7 the root pom's own profile", hWith(map[string]string{
			"pom.xml": hRoot("app", hProps("lib.version", "1.2.3"), hDeps(r4dep("g", "m", "${lib.version}")), hProfiles(hProfile("f", hFile("exists", root), hNineSet))),
		}, "rootmarker", "x"), "pom.xml", "g:m=9.9.9|"},
		{"X8 a -D of that name changes nothing", hWith(hFileProfile("exists", root), "app/rootmarker", "x", ".mvn/maven.config", "-Dproject.rootDirectory=app\n"), "app/pom.xml", "g:m=1.2.3|"},
		{"X9 missing, the file absent", hFileProfile("missing", root), "app/pom.xml", "g:m=9.9.9|"},
		{"X11 a property of the pom of that name changes nothing", hWith(wr1RootTree(hProps("lib.version", "1.2.3", "project.rootDirectory", "nothere"),
			hProfiles(hProfile("f", hFile("exists", root), hNineSet))), "rootmarker", "x"), "app/pom.xml", "g:m=9.9.9|"},
		// Not Maven's: the root directory's own name with "rootmarker" after
		// it names a directory beside the clone, which is the building
		// machine's.
		{"X5 no separator after it, at the clone's top", hWith(hFileProfile("exists", "${project.rootDirectory}rootmarker"), "rootmarker", "x"), "app/pom.xml", "g:m=|" + model.VersionReasonProfileNotDetermined},
		{"X10 a -D of maven.config moves maven.multiModuleProjectDirectory", hWith(hFileProfile("exists", root), "rootmarker", "x", ".mvn/maven.config", "-Dmaven.multiModuleProjectDirectory=app\n"), "app/pom.xml", "g:m=9.9.9|"},
	})
}

// mvnRootDirectory itself: with no .mvn from the pom upwards, a command
// line that moves maven.multiModuleProjectDirectory, or is not read, leaves
// it not known.
func TestMvnRootDirectoryFallsBackToTheStartAndNoFurther(t *testing.T) {
	root := writeTree(t, map[string]string{"a/b/pom.xml": "x", "c/.mvn/keep": "", "c/d/pom.xml": "x"})
	at := func(rel string) string { return filepath.Join(root, filepath.FromSlash(rel)) }
	for _, c := range []struct {
		name    string
		b       *mvnBuild
		basedir string
		want    string
		known   bool
	}{
		{"a .mvn above the pom", &mvnBuild{start: at("c")}, at("c/d"), at("c"), true},
		{"none: the start", &mvnBuild{start: at("a")}, at("a/b"), at("a"), true},
		// As read makes it: configDir is mvnConfigDir from the start
		// (fallbackRoot; whole-chunk review 2, M2-1).
		{"none: a start with a .mvn above it", &mvnBuild{start: at("c/d"), configDir: at("c")}, at("a/b"), at("c"), true},
		{"none: a merge whose parts' fallbacks differ", &mvnBuild{start: at("a"), rootUnknown: true}, at("a/b"), "", false},
		{"none, the command line not read", &mvnBuild{start: at("a"), unread: model.VersionReasonValueNotRead}, at("a/b"), "", false},
		{"none, the command line moves it", &mvnBuild{start: at("a"), user: map[string]string{"maven.multiModuleProjectDirectory": "x"}}, at("a/b"), "", false},
		{"none, no build", nil, at("a/b"), "", false},
	} {
		if dir, known := mvnRootDirectory(c.b, root, c.basedir); dir != c.want || known != c.known {
			t.Errorf("%s: %q %t; want %q %t", c.name, dir, known, c.want, c.known)
		}
	}
}

// M-3: ${session.rootDirectory} and ${session.topDirectory} in a -D of
// maven.config are resolved by Maven before any pom is read, to directories
// of the building machine: the -D is set, to a value the reader does not
// write (probes Z1 to Z5). A <file> activation by it, and a version, are
// withheld; a <property> activation that asks only that it is set is
// decided.
func TestWholeReviewSessionDirectoriesInMavenConfig(t *testing.T) {
	withheld := "g:m=|" + model.VersionReasonProfileNotDetermined
	r29Check(t, []r29Case{
		{"Z1 session.rootDirectory, a file activation", hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dv=${session.rootDirectory}/rootmarker\n"), "app/pom.xml", withheld},
		{"Z2 maven.multiModuleProjectDirectory, a file activation", hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dv=${maven.multiModuleProjectDirectory}/rootmarker\n"), "app/pom.xml", withheld},
		{"Z3 session.topDirectory, a file activation", hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dv=${session.topDirectory}/rootmarker\n"), "app/pom.xml", withheld},
		{"Z4 through another -D", hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dv=${w}/rootmarker\n-Dw=${session.rootDirectory}\n"), "app/pom.xml", withheld},
		{"Z4b through another -D, the other way round", hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dw=${v}/rootmarker\n-Dv=${session.rootDirectory}\n"), "app/pom.xml", withheld},
		{"Z8 a CI-friendly name an imported BOM reads", map[string]string{
			".mvn/maven.config": "-Drevision=${session.rootDirectory}\n",
			"pom.xml":           hRoot("root", hModules("app", "bom")),
			"app/pom.xml":       hChild("root", "", "app", hManaged(r4import("t", "bom", "1")), hDeps(r4dep("g", "m", ""))),
			"bom/pom.xml":       hBom(hProps("revision", "5.0"), hManaged(r4dep("g", "m", "${revision}"))),
		}, "app/pom.xml", "g:m=|" + model.VersionReasonValueNotRead},
		// Not Maven's alone: a pom two builds build, one of which sets v to
		// a session directory and one of which does not set it: they decide
		// the profile differently, and its version is withheld.
		{"Z9 two builds, one setting it", map[string]string{
			"r1/.mvn/maven.config": "-Dv=${session.rootDirectory}\n",
			"r1/pom.xml":           hRoot("r1", hModules("../m")),
			"r2/pom.xml":           hRoot("r2", hModules("../m")),
			"m/pom.xml": hPom(hID("m"), hProps("lib.version", "1.2.3"), hDeps(r4dep("g", "m", "${lib.version}")),
				hProfiles(hProfile("f", hProperty("v", ""), hNineSet))),
		}, "m/pom.xml", withheld},
		{"Z10 one BOM, imported by a build that sets revision so", wr1TwoImporters(), "app1/pom.xml", "g:m=|" + model.VersionReasonValueNotRead},
		{"Z10 one BOM, imported by a build that does not", wr1TwoImporters(), "app2/pom.xml", "g:m=5.0|"},
		{"Z5 a property activation: set", hWith(hManagedTree(hProfiles(hProfile("f", hProperty("v", ""), hNineSet))), ".mvn/maven.config", "-Dv=${session.rootDirectory}\n"), "app/pom.xml", "g:m=9.9.9|"},
		{"Z6 a version", map[string]string{
			".mvn/maven.config": "-Dv=${session.rootDirectory}\n",
			"pom.xml":           hRoot("root", hModules("app")),
			"app/pom.xml":       hChild("root", "", "app", hDeps(r4dep("g", "m", "${v}"))),
		}, "app/pom.xml", "g:m=|" + model.VersionReasonValueNotRead},
		{"Z7 a -D named session.rootDirectory is not the session's", map[string]string{
			".mvn/maven.config": "-Dsession.rootDirectory=9.0\n-Dv=${session.rootDirectory}\n",
			"pom.xml":           hRoot("root", hModules("app")),
			"app/pom.xml":       hChild("root", "", "app", hDeps(r4dep("g", "m", "${v}"))),
		}, "app/pom.xml", "g:m=|" + model.VersionReasonValueNotRead},
	})
}

// wr1TwoImporters is one BOM that two builds import, the first of which
// sets revision to a session directory: the BOM's model in one is not the
// other's.
func wr1TwoImporters() map[string]string {
	return map[string]string{
		"r1/.mvn/maven.config": "-Drevision=${session.rootDirectory}\n",
		"r1/pom.xml":           hRoot("r1", hModules("../app1", "../bom")),
		"r2/pom.xml":           hRoot("r2", hModules("../app2", "../bom")),
		"app1/pom.xml":         hPom(hID("app1"), hManaged(r4import("t", "bom", "1")), hDeps(r4dep("g", "m", ""))),
		"app2/pom.xml":         hPom(hID("app2"), hManaged(r4import("t", "bom", "1")), hDeps(r4dep("g", "m", ""))),
		"bom/pom.xml":          hBom(hProps("revision", "5.0"), hManaged(r4dep("g", "m", "${revision}"))),
	}
}

// M-5: a -D of maven.config whose value refers back to itself, at once or
// through others, stops Maven before it reads a pom ("Detected the
// following recursive expression cycle"; probes U1, U2, and a
// self-reference): the build's command line is not read, and every value
// that rests on it is withheld, the same every time.
func TestWholeReviewACyclicDefineIsABuildMavenDoesNotStart(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	r29Check(t, []r29Case{
		{"U1 a cycle, the pom setting one of its names", map[string]string{
			".mvn/maven.config": "-Da=${b}\n-Db=${a}\n",
			"pom.xml":           hRoot("root", hModules("app"), hProps("b", "7")),
			"app/pom.xml":       hChild("root", "", "app", hDeps(r4dep("g", "m", "${a}"))),
		}, "app/pom.xml", notRead},
		{"U2 a cycle with a literal tail", map[string]string{
			".mvn/maven.config": "-Da=${b}\n-Db=1${a}\n",
			"pom.xml":           hRoot("root", hModules("app")),
			"app/pom.xml":       hChild("root", "", "app", hDeps(r4dep("g", "m", "${b}"))),
		}, "app/pom.xml", notRead},
		{"U3 a self-reference", map[string]string{
			".mvn/maven.config": "-Da=x${a}\n",
			"pom.xml":           hRoot("root", hModules("app")),
			"app/pom.xml":       hChild("root", "", "app", hDeps(r4dep("g", "m", "${a}"))),
		}, "app/pom.xml", notRead},
		{"U4 a cycle no pom names", hWith(hManagedTree(), ".mvn/maven.config", "-Da=${b}\n-Db=${a}\n"), "app/pom.xml", notRead},
		{"U5 a chain, no cycle", map[string]string{
			".mvn/maven.config": "-Da=${b}\n-Db=${c}\n-Dc=1.5\n",
			"pom.xml":           hRoot("root", hModules("app")),
			"app/pom.xml":       hChild("root", "", "app", hDeps(r4dep("g", "m", "${a}"))),
		}, "app/pom.xml", "g:m=1.5|"},
	})
	for i := 0; i < 50; i++ {
		args, verdict := mvnConfigArguments("-Dc=${a}\n-Da=${b}\n-Db=${c}\n-Dz=1\n")
		if verdict != mvnConfigRead {
			t.Fatal(verdict)
		}
		b := &mvnBuild{user: args.user}
		if got := b.resolveUserValues(nil); strings.Join(got, " ") != "a b c a" {
			t.Fatalf("run %d: cycle %q; want a b c a, every time", i, got)
		}
	}
}

// M-I1: a tree two builds build, each with an extensions.xml of its own,
// records the extensions of both, in the order of their poms, every time
// (the first list met in a map's order was kept).
func TestWholeReviewATreesExtensionsAreEveryBuildsInOrder(t *testing.T) {
	ext := func(a string) string {
		return "<extensions><extension><groupId>e</groupId><artifactId>" + a + "</artifactId><version>1</version></extension></extensions>\n"
	}
	files := map[string]string{
		"a/.mvn/extensions.xml": ext("one"),
		"a/pom.xml":             hRoot("a", hManaged(r4dep("g", "m", "1.0"))),
		"b/.mvn/extensions.xml": ext("two"),
		"b/pom.xml":             hChild("a", "../a/pom.xml", "b", hDeps(r4dep("g", "m", ""))),
	}
	want := []MavenTreeExtensions{{Root: "a/pom.xml", Extensions: []string{"e:one:1", "e:two:1"}}}
	for i := 0; i < 20; i++ {
		if _, res := readTree(t, nil, files); !reflect.DeepEqual(res.Extensions, want) {
			t.Fatalf("run %d: %+v; want %+v", i, res.Extensions, want)
		}
	}
}

// M-1: a tree is whole by the imports its models make: an entry that is no
// import in its model names no BOM that must be obtained; one that may be
// an import, by a value the reader does not know, or that is one and
// cannot be obtained, leaves the tree not whole.
func TestWholeReviewATreeIsWholeByItsInterpolatedImports(t *testing.T) {
	tree := func(scope string) map[string]string {
		return map[string]string{"pom.xml": hRoot("app", hProps("sc", scope),
			hManaged(wr1Import("pom", "${sc}", "nowhere"), r4dep("com.acme", "unused", "3.0")), hDeps(r4dep("g", "m", "1")))}
	}
	for _, c := range []struct {
		scope, why string
	}{
		{"compile", ""},
		{"import", "an imported BOM could not be obtained"},
		{"${env.AVELOXIS_SCOPE}", "an imported BOM could not be obtained"},
	} {
		_, res := readTree(t, nil, tree(c.scope))
		var got string
		if len(res.NotWhole) == 1 {
			got = res.NotWhole[0].Reason
		} else if len(res.NotWhole) > 1 {
			got = fmt.Sprint(res.NotWhole)
		}
		if got != c.why {
			t.Errorf("scope %s: not whole %q; want %q", c.scope, got, c.why)
		}
	}
}
