// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// What the two pre-apply reviews of the stages found (reviews 15a and
// 15b), pinned where no build tool is needed. The trees the tool was run
// over, with its answers, are cases of testdata/maven_corpus/r4-15a; each
// test here names the finding it pins.

// r15Rows reads the pom at rel of a tree of files, "name=version|reason"
// for each row that is not a managed entry, in the order written.
func r15Rows(t *testing.T, files map[string]string, rel string, src PomSource) string {
	t.Helper()
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	if src != nil {
		w.SetPomSource(src)
	}
	var out []string
	for _, d := range w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{}).Deps {
		if !d.ManagedEntry {
			out = append(out, d.Name+"="+d.Version+"|"+d.VersionReason)
		}
	}
	return strings.Join(out, " ")
}

// 15a F1: the parent's artifactId by each of its spellings, in a version and
// in an artifactId (probes F1 of batch 13; cases b49, c19, c20, c24). Before,
// the row whose artifactId was written with it was dropped, and a version
// stored with the reference in it.
func TestTheParentsCoordinatesByEverySpelling(t *testing.T) {
	for _, ref := range []string{"project.parent.artifactId", "parent.artifactId", "pom.parent.artifactId"} {
		files := map[string]string{
			"pom.xml":     hRoot("root", hModules("app")),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("t", "${"+ref+"}-core", "1"), r4dep("g", "m", "1-${"+ref+"}"))),
		}
		if got := r15Rows(t, files, "app/pom.xml", nil); got != "t:root-core=1| g:m=1-root|" {
			t.Errorf("${%s}: rows %q; want t:root-core=1 and g:m=1-root", ref, got)
		}
	}
	for ref, want := range map[string]string{"pom.parent.groupId": "1-t", "project.parent.groupId": "1-t", "pom.parent.version": "1-1", "project.parent.version": "1-1"} {
		files := map[string]string{"pom.xml": hRoot("root", hModules("app")), "app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", "1-${"+ref+"}")))}
		if got := r15Rows(t, files, "app/pom.xml", nil); got != "g:m="+want+"|" {
			t.Errorf("${%s}: rows %q; want g:m=%s", ref, got, want)
		}
	}
}

// 15a F1: a declaration that names no package is never dropped in silence.
func TestADeclarationThatNamesNoPackageIsLogged(t *testing.T) {
	var log bytes.Buffer
	root := writeTree(t, map[string]string{"pom.xml": hRoot("root", hDeps(r4dep("${nowhere}", "m", "1"), r4dep("g", "n", "1")))})
	w := NewWalk(root, slog.New(slog.NewTextHandler(&log, nil)))
	got := w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps
	if len(got) != 1 || got[0].Name != "g:n" {
		t.Fatalf("rows %+v; want g:n alone", got)
	}
	if !strings.Contains(log.String(), "are not recorded") || !strings.Contains(log.String(), "declarations=1") {
		t.Errorf("the declaration that names no package was not logged:\n%s", log.String())
	}
}

// 15a F2: a -D of revision, sha1 or changelist reaches an imported pom, and
// no other -D does (probes F2 to F2e of batch 13); two builds that give it
// another value each read the imported pom with their own.
func TestACIFriendlyNameReachesAnImportedPom(t *testing.T) {
	bom := func(name string) string {
		return hRoot("bom", hProps(name, "1"), hManaged(r4dep("g", "m", "${"+name+"}")),
			hProfiles(hProfile("d", hByDefault, hProps(name, "4"))))
	}
	for name, want := range map[string]string{"revision": "7", "sha1": "7", "changelist": "7", "lib.version": "4", "rev": "4"} {
		files := map[string]string{
			"pom.xml":           hRoot("root", hModules("bom"), hManaged(r4import("t", "bom", "1")), hDeps(r4dep("g", "m", ""))),
			"bom/pom.xml":       bom(name),
			".mvn/maven.config": "-D" + name + "=7\n",
		}
		if got := r15Rows(t, files, "pom.xml", nil); got != "g:m="+want+"|" {
			t.Errorf("-D%s=7 and a BOM whose default profile sets it to 4: rows %q; want g:m=%s", name, got, want)
		}
	}
	// A system property of jvm.config does not reach it.
	files := map[string]string{
		"pom.xml":         hRoot("root", hModules("bom"), hManaged(r4import("t", "bom", "1")), hDeps(r4dep("g", "m", ""))),
		"bom/pom.xml":     hRoot("bom", hProps("revision", "1"), hManaged(r4dep("g", "m", "${revision}"))),
		".mvn/jvm.config": "-Drevision=7\n",
	}
	if got := r15Rows(t, files, "pom.xml", nil); got != "g:m=1|" {
		t.Errorf("-Drevision=7 of jvm.config: rows %q; want the BOM's own 1", got)
	}
	// Two builds of one clone, each its own .mvn, one fetched BOM.
	fetched := &RemotePom{Group: "t", Artifact: "rbom", Version: "1", Raw: &RemotePomRaw{Properties: [][2]string{{"revision", "1"}},
		Managed: []RemoteManaged{{Group: "g", Artifact: "m", Version: "${revision}"}}}}
	src := &fakePoms{poms: map[string]*RemotePom{"t:rbom:1": fetched}}
	two := map[string]string{}
	for _, b := range []string{"a", "b"} {
		two[b+"/pom.xml"] = hPom("<groupId>t</groupId><artifactId>"+b+"</artifactId><version>1</version>", hManaged(r4import("t", "rbom", "1")), hDeps(r4dep("g", "m", "")))
		two[b+"/.mvn/maven.config"] = "-Drevision=" + map[string]string{"a": "5", "b": "6"}[b] + "\n"
	}
	root := writeTree(t, two)
	w := NewWalk(root, nil)
	w.SetPomSource(src)
	for b, want := range map[string]string{"a": "5", "b": "6"} {
		for _, d := range w.Read(filepath.Join(root, b, "pom.xml"), Options{}).Deps {
			if d.Name == "g:m" && d.Version != want {
				t.Errorf("build %s: g:m at %q (%s); want its own -Drevision %s", b, d.Version, d.VersionReason, want)
			}
		}
	}
}

// 15a F3: a jvm.config the reader does not read as the JVM is handed it is
// logged, and what rests on the command line is withheld; it is never taken
// for no jvm.config at all.
func TestARejectedJVMConfigIsLoggedAndWithholds(t *testing.T) {
	var log bytes.Buffer
	root := writeTree(t, map[string]string{
		"pom.xml":         hRoot("root", hProps("lib.version", "1"), hDeps(r4dep("g", "m", "${lib.version}"), r4dep("g", "fixed", "2"))),
		".mvn/jvm.config": "nothing -Dx=1\n",
	})
	w := NewWalk(root, slog.New(slog.NewTextHandler(&log, nil)))
	var got []string
	for _, d := range w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		got = append(got, d.Name+"="+d.Version+"|"+d.VersionReason)
	}
	if want := "g:m=|value_not_read g:fixed=2|"; strings.Join(got, " ") != want {
		t.Errorf("rows %q; want %q", strings.Join(got, " "), want)
	}
	if !strings.Contains(log.String(), "jvm.config") {
		t.Errorf("the rejected jvm.config was not logged:\n%s", log.String())
	}
}

// 15a F9: every context the reader does not read as Maven does is one case:
// logged, and what rests on the command line withheld (b16, b93: one was
// withheld and the other read as valid).
func TestEveryRefusedContextIsOneCase(t *testing.T) {
	for name, files := range map[string]map[string]string{
		"two options on one line":   {".mvn/maven.config": "-B -Pci\n"},
		"a byte-order mark":         {".mvn/maven.config": "\ufeff-Dlib.version=3\n"},
		"a line with space first":   {".mvn/maven.config": " -Dlib.version=3\n"},
		"a settings file not there": {".mvn/maven.config": "-s\n.mvn/none.xml\n"},
		"a jvm.config comment":      {".mvn/jvm.config": "# c\n-Dlib.version=3\n"},
		"a quoted jvm value":        {".mvn/jvm.config": "-Dlib.version=\"3 4\"\n"},
	} {
		files["pom.xml"] = hRoot("root", hProps("lib.version", "1"), hDeps(r4dep("g", "m", "${lib.version}")),
			hProfiles(hProfile("ci", "", hProps("lib.version", "9"))))
		if got := r15Rows(t, files, "pom.xml", nil); got != "g:m=|value_not_read" {
			t.Errorf("%s: rows %q; want g:m withheld with value_not_read", name, got)
		}
	}
	if mvnRefusedConfigIsNoConfig {
		t.Error("the decision is that a refused context withholds (review 15a, F9)")
	}
}

// 15a F4 and F6: the entities Maven's pom reader defines, and a CDATA
// section, are read as Maven reads them (b09, b10, b14, c32).
func TestEntitiesAndCDATAAreReadAsMavenReadsThem(t *testing.T) {
	files := map[string]string{
		"pom.xml": hRoot("root", hModules("app"), "<description>a&nbsp;b &copy; 2024 &eacute;</description>", hProps("lib.version", "1"),
			hManaged(r4dep("g", "m", "${lib.version}"))),
		"app/pom.xml": hChild("root", "", "app", "<name>x&nbsp;</name>", hDeps(r4dep("g", "m", ""),
			"<dependency><groupId>g</groupId><artifactId>n</artifactId><version><![CDATA[2.5]]></version></dependency>",
			"<dependency><groupId>g</groupId><artifactId>o</artifactId><version>&#x32;.5</version></dependency>")),
	}
	if got := r15Rows(t, files, "app/pom.xml", nil); got != "g:m=1| g:n=2.5| g:o=2.5|" {
		t.Errorf("rows %q; want g:m=1 (the parent is read), g:n=2.5, g:o=2.5", got)
	}
	if len(mavenXMLEntities) != 248 || mavenXMLEntities["nbsp"] != " " || mavenXMLEntities["copy"] != "©" {
		t.Errorf("the entity table has %d entries; want the 248 of plexus-utils 3.6.2", len(mavenXMLEntities))
	}
	// A <dependency> with white space before its > is a row (c36).
	if got := r15Rows(t, map[string]string{"pom.xml": hRoot("root", "<dependencies><dependency ><groupId>g</groupId><artifactId>m</artifactId><version>1</version></dependency></dependencies>")}, "pom.xml", nil); got != "g:m=1|" {
		t.Errorf("<dependency >: rows %q", got)
	}
}

// 15a F5: the fields of the model a version may be written with, and how
// each is inherited (probes F5 and F5c of batch 13).
func TestTheModelsFields(t *testing.T) {
	body := "<name>N</name><description>D</description><inceptionYear>2020</inceptionYear><organization><name>O</name></organization>" +
		"<licenses><license><name>L</name></license></licenses>"
	refs := []string{"project.name", "project.packaging", "project.description", "project.inceptionYear", "project.organization.name",
		"project.licenses[0].name", "project.build.finalName", "pom.name", "name", "project.url"}
	deps := ""
	for i, ref := range refs {
		deps += r4dep("g", fmt.Sprintf("d%d", i), "v-${"+ref+"}")
	}
	rootPom := hPom(hID("root"), "<packaging>pom</packaging>", body, hModules("app"), hDeps(deps))
	got := r15Rows(t, map[string]string{"pom.xml": rootPom}, "pom.xml", nil)
	want := "g:d0=v-N| g:d1=v-pom| g:d2=v-D| g:d3=v-2020| g:d4=v-O| g:d5=v-L| g:d6=v-root-1| g:d7=v-N| g:d8=v-N| g:d9=|value_not_read"
	if got != want {
		t.Errorf("the root:\n got %s\nwant %s", got, want)
	}
	// The child: name is not inherited (Maven refuses it), packaging is its
	// own (jar), the rest is inherited, finalName is its own.
	got = r15Rows(t, map[string]string{"pom.xml": rootPom, "app/pom.xml": hChild("root", "", "app", hDeps(deps))}, "app/pom.xml", nil)
	want = "g:d0=|value_not_read g:d1=v-jar| g:d2=v-D| g:d3=v-2020| g:d4=v-O| g:d5=v-L| g:d6=v-app-1| g:d7=|value_not_read g:d8=|value_not_read g:d9=|value_not_read"
	if got != want {
		t.Errorf("the child:\n got %s\nwant %s", got, want)
	}
}

// 15a F7: two aggregators that list one module: one root for the build,
// whatever pom is read first (b73).
func TestABuildWithTwoAggregatorsHasOneRoot(t *testing.T) {
	files := map[string]string{
		".mvn/maven.config": "-Dlib.version=8\n",
		"app/.mvn/keep":     "",
		"pom.xml":           hRoot("root", hModules("app"), hProps("lib.version", "1"), hManaged(r4dep("g", "m", "${lib.version}"))),
		"dist/pom.xml":      hRoot("dist", hModules("../app")),
		"app/pom.xml":       hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
	}
	for _, order := range [][]string{{"app/pom.xml"}, {"dist/pom.xml", "app/pom.xml"}, {"pom.xml", "dist/pom.xml", "app/pom.xml"}} {
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		var last []model.LibyearDep
		for _, rel := range order {
			last = w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{}).Deps
		}
		if len(last) != 1 || last[0].Version != "8" {
			t.Errorf("read in the order %v: app's g:m is %+v; want 8, the root's .mvn", order, last)
		}
	}
	roots := []string{"/c/z/pom.xml", "/c/pom.xml", "/c/b/pom.xml"}
	sort.Slice(roots, func(i, j int) bool { return mvnRootBefore(roots[i], roots[j]) })
	if strings.Join(roots, " ") != "/c/pom.xml /c/b/pom.xml /c/z/pom.xml" {
		t.Errorf("the roots in order: %v", roots)
	}
}

// 15a F8: the <jdk> and <os> activators decided for every machine that runs
// Maven 3.10.0, and those that are not.
func TestTheMachinesActivatorsThatAreDecided(t *testing.T) {
	for v, want := range map[string]mvnTri{
		"[1.8,)": mvnOn, "(,1.8)": mvnOff, "[1.0,1.1)": mvnOff, "!1.4": mvnOn, "1.4": mvnOff, "1.7": mvnOff, "!1.7": mvnOn,
		"[1.7,)": mvnOn, "(1.8,)": mvnUnknown, "[1.8,9)": mvnUnknown, "[9,)": mvnUnknown, "1.8": mvnUnknown, "!1.8": mvnUnknown,
		"(,1.5],[1.8,)": mvnUnknown, "11": mvnUnknown, "1.": mvnUnknown, "1.80": mvnOff, "[a,)": mvnUnknown, "": mvnUnknown,
	} {
		if got := mvnJDKTruth(v); got != want {
			t.Errorf("<jdk>%s</jdk>: %v, want %v", v, got, want)
		}
	}
	// No <os><family> is decided (TestNoOSFamilyIsDecided says why a text
	// outside Maven's eleven names is the machine's too).
	for family, want := range map[string]mvnTri{"zzz": mvnUnknown, "ZZZ": mvnUnknown, "!zzz": mvnUnknown, "unix": mvnUnknown, "Windows": mvnUnknown, "!mac": mvnUnknown} {
		a := pomActivation{machine: true, osFamily: family}
		if got := a.machineTruth(); got != want {
			t.Errorf("<os><family>%s</family>: %v, want %v", family, got, want)
		}
	}
	if (pomActivation{machine: true, osFamily: "zzz", osOther: true}).machineTruth() != mvnUnknown {
		t.Error("a family beside a name: neither is decided")
	}
	if (pomActivation{machine: true}).machineTruth() != mvnUnknown {
		t.Error("an activation that does not say what its machine activators are is not decided")
	}
	if len(mvnMinimumJava) != 2 || mvnMinimumJava[0] != 1 || mvnMinimumJava[1] != 8 {
		t.Errorf("the oldest Java is %v; maven-core 3.10.0 is class-file version 52, Java 8", mvnMinimumJava)
	}
}

// 15a F8 (the mutant S9 of review 15b): a default profile whose own
// activator is the machine's, beside another profile whose state is the
// machine's, is not on: it may be switched off. The mutant stored 5.
func TestADefaultProfileBesideAnUnknownOneIsNotDecided(t *testing.T) {
	files := map[string]string{"pom.xml": hRoot("root", hProps("v", "1"), hDeps(r4dep("g", "m", "${v}")),
		hProfiles(hProfile("d", hByDefault+hByMachine, hProps("v", "5")), hProfile("j", "<jdk>[21,)</jdk>", hProps("w", "2"))))}
	if got := r15Rows(t, files, "pom.xml", nil); got != "g:m=|profile_not_determined" {
		t.Errorf("rows %q; want g:m withheld, not determined", got)
	}
}

// The mutant S1b: a <property> activator written with !value holds when the
// property has another value, and not when it has that one.
func TestANegatedPropertyValue(t *testing.T) {
	for given, want := range map[string]string{"-Dx=1\n": "g:m=1|", "-Dx=2\n": "g:m=9|", "": "g:m=9|"} {
		files := map[string]string{".mvn/maven.config": given, "pom.xml": hRoot("root", hProps("v", "1"), hDeps(r4dep("g", "m", "${v}")),
			hProfiles(hProfile("p", "<property><name>x</name><value>!1</value></property>", hProps("v", "9"))))}
		if got := r15Rows(t, files, "pom.xml", nil); got != want {
			t.Errorf("x=!1 with %q: rows %q; want %q", given, got, want)
		}
	}
}

// The mutant S5: ${basedir} is the directory of the pom on the building
// machine, before any property of that name.
func TestBasedirIsTheMachinesBeforeAProperty(t *testing.T) {
	for _, ref := range []string{"basedir", "project.basedir", "maven.build.timestamp"} {
		files := map[string]string{"pom.xml": hRoot("root", hProps(ref, "9"), hDeps(r4dep("g", "m", "${"+ref+"}")))}
		if got := r15Rows(t, files, "pom.xml", nil); got != "g:m=|value_not_read" {
			t.Errorf("${%s} with a property of that name: rows %q; want it withheld", ref, got)
		}
	}
}

// The mutant S8: one imported pom read with more than mvnImportContexts
// command lines; what it manages for the builds past that is not known.
func TestTheImportContextsBound(t *testing.T) {
	var profiles strings.Builder
	for i := 0; i <= mvnImportContexts; i++ {
		fmt.Fprintf(&profiles, "<profile><id>p%d</id><activation><property><name>k%d</name></property></activation><properties><x>%d</x></properties></profile>", i, i, i)
	}
	fetched, err := ParseRemotePom("<project><groupId>t</groupId><artifactId>rbom</artifactId><version>1</version><dependencyManagement><dependencies>" +
		r4dep("g", "m", "1") + "</dependencies></dependencyManagement><profiles>" + profiles.String() + "</profiles></project>")
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for i := 0; i <= mvnImportContexts; i++ {
		files[fmt.Sprintf("b%02d/pom.xml", i)] = hPom(fmt.Sprintf("<groupId>t</groupId><artifactId>b%d</artifactId><version>1</version>", i),
			hManaged(r4import("t", "rbom", "1")), hDeps(r4dep("g", "m", "")))
		files[fmt.Sprintf("b%02d/.mvn/maven.config", i)] = fmt.Sprintf("-Dk%d=1\n", i)
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	w.SetPomSource(&fakePoms{poms: map[string]*RemotePom{"t:rbom:1": fetched}})
	withheld := 0
	for i := 0; i <= mvnImportContexts; i++ {
		for _, d := range w.Read(filepath.Join(root, fmt.Sprintf("b%02d", i), "pom.xml"), Options{}).Deps {
			switch {
			case d.Version == "1":
			case d.VersionReason == model.VersionReasonInheritedLookupFailed:
				withheld++
			default:
				t.Errorf("build %d: g:m at %q (%s)", i, d.Version, d.VersionReason)
			}
		}
	}
	if withheld != 1 {
		t.Errorf("%d builds past the bound were withheld; want the one past %d", withheld, mvnImportContexts)
	}
}

// 15b F1: the settings file maven.config names is looked for inside the
// clone alone, a step at a time and through no link: through a link of the
// clone, outside it, and absent outside it, the answer is the same whether
// or not a file is there (the reader is no oracle on the host).
func TestTheSettingsFileIsNoOracleOnTheHost(t *testing.T) {
	outside := writeTree(t, map[string]string{"there.xml": "<settings/>"})
	answer := func(config string, link bool) string {
		root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/maven.config": strings.ReplaceAll(config, "OUT", outside)})
		if link {
			if err := os.Symlink(outside, filepath.Join(root, "out")); err != nil {
				t.Fatalf("a symbolic link could not be made: %v", err)
			}
		}
		return secRead(t, root, "pom.xml")
	}
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	for name, pair := range map[string][2]string{
		"through a link of the clone": {"-Dlib.version=7\n-s\nout/there.xml\n", "-Dlib.version=7\n-s\nout/absent.xml\n"},
		"at an absolute path":         {"-Dlib.version=7\n-s\nOUT/there.xml\n", "-Dlib.version=7\n-s\nOUT/absent.xml\n"},
	} {
		there, absent := answer(pair[0], true), answer(pair[1], true)
		if there != absent || there != notRead {
			t.Errorf("%s: a file there gives %q, one absent %q; want both %q", name, there, absent, notRead)
		}
	}
	// cloneEntry, by its parts (the mutant C3 dropped the check that a
	// place is inside the clone); a settings file is not read at all now
	// (review 41), so whether it is there decides nothing.
	root := writeTree(t, map[string]string{"pom.xml": "<project/>", "in.xml": "<settings/>"})
	if err := os.Symlink(outside, filepath.Join(root, "out")); err != nil {
		t.Fatalf("a symbolic link could not be made: %v", err)
	}
	for path, want := range map[string]mvnTri{
		filepath.Join(root, "in.xml"): mvnOn, filepath.Join(root, "absent.xml"): mvnOff, filepath.Join(root, "out", "there.xml"): mvnUnknown,
		filepath.Join(root, "out", "absent.xml"): mvnUnknown, filepath.Join(outside, "there.xml"): mvnUnknown, filepath.Join(outside, "absent.xml"): mvnUnknown,
		filepath.Join(root, "in.xml", "below"): mvnOff, root: mvnOn,
	} {
		if _, got := cloneEntry(root, path); got != want {
			t.Errorf("cloneEntry(%s): %v, want %v", path, got, want)
		}
	}
}

// 15b F2: a parent's profiles that carry nothing, decided again in each
// module's directory, do not make a copy of the parent per module.
func TestContentlessProfilesMakeNoCopyPerModule(t *testing.T) {
	var managed, profiles strings.Builder
	for i := 0; i < 200; i++ {
		managed.WriteString(r4dep("g", fmt.Sprintf("a%d", i), "1"))
	}
	const flags = 4
	for i := 0; i < flags; i++ {
		fmt.Fprintf(&profiles, "<profile><id>p%d</id><activation><file><exists>k%d</exists></file></activation></profile>", i, i)
	}
	files := map[string]string{"pom.xml": hRoot("root", func() string {
		mods := ""
		for j := 0; j < 1<<flags; j++ {
			mods += fmt.Sprintf("<module>d%d</module>", j)
		}
		return "<modules>" + mods + "</modules>"
	}(), hManaged(managed.String()), "<profiles>"+profiles.String()+"</profiles>")}
	for j := 0; j < 1<<flags; j++ {
		files[fmt.Sprintf("d%d/pom.xml", j)] = hChild("root", "", fmt.Sprintf("m%d", j), hDeps(r4dep("g", "a1", "")))
		for i := 0; i < flags; i++ {
			if j&(1<<i) != 0 {
				files[fmt.Sprintf("d%d/k%d", j, i)] = ""
			}
		}
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	for j := 0; j < 1<<flags; j++ {
		for _, d := range w.Read(filepath.Join(root, fmt.Sprintf("d%d", j), "pom.xml"), Options{}).Deps {
			if d.Version != "1" {
				t.Fatalf("module %d: %+v", j, d)
			}
		}
	}
	parent := w.pom.model(filepath.Join(root, "pom.xml"))
	if len(parent.injected) != 1 {
		t.Errorf("the parent is held %d ways for %d outcomes of profiles that carry nothing; want 1", len(parent.injected), 1<<flags)
	}
	for _, in := range parent.injected {
		if in.m != parent {
			t.Error("the parent was copied for profiles that carry nothing")
		}
	}
}

// 15b F8: a -D of maven.config whose value holds a control byte, or bytes
// that are not UTF-8, gives no version.
func TestAValueThatIsNoTextIsNoVersion(t *testing.T) {
	for _, value := range []string{"7\x1b[31m", "7\x01", "7\xff"} {
		root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/maven.config": "-Dlib.version=" + value + "\n"})
		if got := secRead(t, root, "pom.xml"); got != "g:m=|"+model.VersionReasonValueNotRead {
			t.Errorf("-Dlib.version=%q: rows %q; want withheld", value, got)
		}
	}
}

// 15b F9: a pom read by its text (one that is not well-formed) cannot forge
// profile_not_determined with a NUL in a property.
func TestANulInAPomReadByItsTextForgesNoReason(t *testing.T) {
	pom := "<project><groupId>t</groupId><artifactId>r</artifactId><version>1</version><properties><v>\x00profile-not-determined</v></properties>" +
		"<dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>${v}</version></dependency></dependencies><unclosed></project>"
	for _, d := range ParsePomXMLVersions(pom) {
		if d.VersionReason == model.VersionReasonProfileNotDetermined {
			t.Errorf("a NUL in a property forged %s: %+v", d.VersionReason, d)
		}
	}
}

// 15b F11, review 16 L2: an extensions.xml that does not read is one Maven
// does not start with: the build's rows are withheld, and it is said (the
// reader's error at DEBUG, the decision at WARN).
func TestAnExtensionsFileThatDoesNotReadIsLogged(t *testing.T) {
	var log bytes.Buffer
	root := writeTree(t, map[string]string{"pom.xml": secPomText(""), ".mvn/extensions.xml": "<extensions><extension>"})
	w := NewWalk(root, slog.New(slog.NewTextHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug})))
	deps := w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps
	if !strings.Contains(log.String(), "extensions.xml is refused") || !strings.Contains(log.String(), "level=DEBUG") ||
		!strings.Contains(log.String(), "extensions.xml is not one Maven reads") || !strings.Contains(log.String(), "level=WARN") {
		t.Errorf("not logged at DEBUG and WARN:\n%s", log.String())
	}
	for _, d := range deps {
		if d.Version != "" || d.VersionReason != model.VersionReasonValueNotRead {
			t.Errorf("a row of a build Maven does not start: %+v", d)
		}
	}
}

// The tree-whole verdict's arms (the mutant P1, and the arms the retired
// randomized check covered): an imported BOM with a profile of the machine
// that manages something, a build whose .mvn could not be read, and a
// settings profile of the machine, each make the tree not whole.
func TestTheTreeWholeVerdictsArms(t *testing.T) {
	verdict := func(files map[string]string) MavenManaged {
		root := writeTree(t, files)
		if strings.Contains(files["link"], "yes") {
			if err := os.Remove(filepath.Join(root, ".mvn", "maven.config")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(root, "elsewhere"), filepath.Join(root, ".mvn", "maven.config")); err != nil {
				t.Fatalf("a symbolic link could not be made: %v", err)
			}
		}
		w := NewWalk(root, nil)
		var all []model.LibyearDep
		for _, rel := range []string{"pom.xml", "app/pom.xml"} {
			for _, d := range w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{}).Deps {
				d.ManifestPath = rel
				all = append(all, d)
			}
		}
		return w.SettleMavenManaged(all)
	}
	base := func(extra ...string) map[string]string {
		files := map[string]string{
			"pom.xml":     hRoot("root", hModules("app", "bom"), hManaged(r4dep("g", "unused", "5.0"), r4import("t", "bom", "1"))),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
			"bom/pom.xml": hRoot("bom", hManaged(r4dep("g", "m", "1"))),
		}
		for i := 0; i+1 < len(extra); i += 2 {
			files[extra[i]] = extra[i+1]
		}
		return files
	}
	if v := verdict(base()); len(v.NotWhole) != 0 {
		t.Fatalf("the premise: the plain tree is not whole %+v", v.NotWhole)
	}
	for name, c := range map[string]struct {
		files map[string]string
		why   string
	}{
		"an imported BOM's machine profile": {base("bom/pom.xml", hRoot("bom", hManaged(r4dep("g", "m", "1")),
			hProfiles(hProfile("j", hByMachine, hManaged(r4dep("g", "m", "2")))))), "an imported BOM could not be read whole"},
		"a .mvn that could not be read": {base(".mvn/maven.config", "-Dx=1\n", "elsewhere", "-Dx=2\n", "link", "yes"), "command line (.mvn) could not be read"},
		// A build that names a settings file is not read (review 41).
		"a settings file": {base(".mvn/maven.config", "-s\ns.xml\n", "s.xml", `<settings/>`), "command line (.mvn) could not be read"},
	} {
		v := verdict(c.files)
		if len(v.NotWhole) != 1 || !strings.Contains(v.NotWhole[0].Reason, c.why) {
			t.Errorf("%s: not whole %+v; want the tree, for %q", name, v.NotWhole, c.why)
		}
	}
}
