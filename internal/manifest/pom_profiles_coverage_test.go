// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.29.277, the rest of pom_profiles.go and of what it added to pom_tree.go:
// the inputs no test of pom_profiles_test.go reads. Each test writes a small
// tree, reads it as the analysis does (NewWalk, Read) and pins what the
// reader answers; the comments say what Maven does with the same tree, as
// the rules at the top of pom_profiles.go and the comments at each site give
// it. None of these trees is one the build-tool harness runs Maven over.

// covRows are the declared dependencies of the pom at rel, in the order
// written, each as "name=version|reason": the rows the reader answers with,
// the entries of dependencyManagement left out.
func covRows(t *testing.T, files map[string]string, rel string, src PomSource) []string {
	t.Helper()
	return covRowsIn(t, writeTree(t, files), rel, src)
}

// covRowsIn is covRows for a tree that is already written.
func covRowsIn(t *testing.T, root, rel string, src PomSource) []string {
	t.Helper()
	w := NewWalk(root, nil)
	if src != nil {
		w.SetPomSource(src)
	}
	got := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	if got.Failure != nil {
		t.Fatalf("%s: %v", rel, got.Failure)
	}
	var out []string
	for _, d := range got.Deps {
		for _, text := range []string{d.Name, d.Version, d.Requirement} {
			if strings.ContainsRune(text, 0) {
				t.Errorf("%s: a row holds the mark of a value that is not determined: %q", rel, text)
			}
		}
		if !d.ManagedEntry {
			out = append(out, d.Name+"="+d.Version+"|"+d.VersionReason)
		}
	}
	return out
}

// covWant compares the rows a reading gave with the ones it should give.
func covWant(t *testing.T, what string, got []string, want ...string) {
	t.Helper()
	if strings.Join(got, "  ") != strings.Join(want, "  ") {
		t.Errorf("%s:\n  rows %q\n  want %q", what, got, want)
	}
}

// covKinded is a dependency, or a managed entry, with a type and a
// classifier, each left out when "".
func covKinded(group, artifact, version, typ, classifier string) string {
	s := "<dependency><groupId>" + group + "</groupId><artifactId>" + artifact + "</artifactId>"
	for _, part := range [][2]string{{"version", version}, {"type", typ}, {"classifier", classifier}} {
		if part[1] != "" {
			s += "<" + part[0] + ">" + part[1] + "</" + part[0] + ">"
		}
	}
	return s + "</dependency>"
}

// covUndetermined is the row of a dependency whose version is withheld
// because a profile's activation is the building machine's.
func covUndetermined(name string) string {
	return name + "=|" + model.VersionReasonProfileNotDetermined
}

// An <activation> element that is not well-formed is read, by the file's
// own reader, for its activeByDefault alone (pomActivationOf: "as it was
// before 0.29.277"). Maven does not build such a pom at all (it is not XML),
// and the tree's reader cannot decode it, so the file's own reader is the
// only one that answers, alone or in a clone.
func TestAMalformedActivationIsReadForActiveByDefaultAlone(t *testing.T) {
	pom := func(activation string) string {
		// The activation's text is written out: hProfile would close it.
		return hPom(hID("app"), hProps("v", "1.0"), hDeps(r4dep("g", "x", "${v}")),
			"<profiles><profile><id>p</id><activation>"+activation+"</activation>"+hProps("v", "2.0")+"</profile></profiles>")
	}
	for name, c := range map[string]struct{ activation, want string }{
		// On by default: the profile's value. The <jdk> that is never closed
		// is what makes the element malformed, and is not read.
		"active by default, and an element that is not closed": {hByDefault + "<jdk>[1.8,)", "g:x=2.0|"},
		"TRUE, and an element that is not closed":              {"<activeByDefault> TRUE </activeByDefault><os>", "g:x=2.0|"},
		// Not active by default: off, whatever else the broken text names.
		"an element that is not closed, alone":         {"<jdk>[1.8,)", "g:x=1.0|"},
		"not active by default, and a stray close tag": {"<activeByDefault>false</activeByDefault></jdk>", "g:x=1.0|"},
		"a property that is not set, cut short":        {"<property><name>!aveloxis.harness.unset</name>", "g:x=1.0|"},
	} {
		var alone []string
		for _, d := range ParsePomXMLVersions(pom(c.activation)) {
			alone = append(alone, d.Name+"="+d.Version+"|"+d.VersionReason)
		}
		covWant(t, name+", the file alone", alone, c.want)
		covWant(t, name+", in its clone", covRows(t, map[string]string{"pom.xml": pom(c.activation)}, "pom.xml", nil), c.want)
	}
}

// A <file> activation whose path cannot be looked at is not known, and the
// profile is neither on nor off: an error from the filesystem that is not
// "there is no such file" is not an answer (SR-5).
func TestAFileThatCannotBeLookedAtDecidesNoProfile(t *testing.T) {
	// A name longer than any file's on this filesystem: the lstat fails
	// with "name too long", which is not "does not exist".
	//
	// REPORTED: Maven's FileProfileActivator asks java.io.File.exists(),
	// which answers false for a name no filesystem can hold, so <exists>
	// leaves the profile off (g:m at the pom's own 1.2.3) and <missing>
	// turns it on (9.9.9), on every machine whose filesystem has the same
	// limit. The reader withholds both. No wrong version is stored; a
	// version that could be given is not.
	long := strings.Repeat("a", 300)
	for _, element := range []string{"exists", "missing"} {
		got := covRows(t, hFileProfile(element, long), "app/pom.xml", nil)
		covWant(t, "a parent's profile activated by <"+element+"> of a 300-byte file name", got, covUndetermined("g:m"))
	}
	if exists, known := (pomProfileEnv{root: t.TempDir(), dir: t.TempDir()}).exists(long); exists || known {
		t.Errorf("a path outside the clone was decided: exists %v, known %v", exists, known)
	}
	// The same activation with a name the filesystem can hold is decided.
	covWant(t, "the same profile, a file name that is merely absent",
		covRows(t, hFileProfile("exists", strings.Repeat("a", 30)), "app/pom.xml", nil), "g:m=1.2.3|")

	// A directory of the clone that may not be searched. The clone Maven
	// builds from is another checkout, where the directory is as git made
	// it and the file below it is there (9.9.9) or not (1.2.3): not known
	// here.
	if os.Geteuid() == 0 {
		t.Skip("running as root: root may search a directory of mode 000, so no lstat below one fails")
	}
	files := hFileProfile("exists", "locked/marker.txt")
	files["app/locked/marker.txt"] = "x"
	root := writeTree(t, files)
	locked := filepath.Join(root, "app", "locked")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	covWant(t, "a parent's profile activated by a file below a directory that may not be searched",
		covRowsIn(t, root, "app/pom.xml", nil), covUndetermined("g:m"))
	if err := os.Chmod(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	covWant(t, "the same tree once the directory may be searched", covRowsIn(t, root, "app/pom.xml", nil), "g:m=9.9.9|")
}

// A profile whose activation is the building machine's imports a BOM that
// the pom imports too, at another version. In Maven a profile's entry
// replaces the pom's entry of the same group, artifact, type and classifier
// where it stands, so with the profile on the FIRST import is another pom:
// nothing an import of this pom gives is determined. What the pom manages
// itself, and what is declared with a version, is.
func TestAnUndecidedProfilesImportInThePlaceOfThePomsOwn(t *testing.T) {
	tree := func(profileImport string) map[string]string {
		return oneBuild(map[string]string{
			"pom.xml": hRoot("root", hManaged(r4dep("g", "keeps", "6.0"), r4import("t", "first", "1")),
				hDeps(r4dep("g", "keeps", ""), r4dep("g", "fromfirst", ""), r4dep("g", "nobody", ""), r4dep("g", "direct", "2.0")),
				hProfiles(hProfile("j", hByJDK, hManaged(profileImport)))),
			"first/pom.xml": r6Bom("first", "g", "fromfirst", "7.0"),
		})
	}
	src := &r8Counting{}
	covWant(t, "the profile imports t:first at another version", covRows(t, tree(r4import("t", "first", "2")), "pom.xml", src),
		"g:keeps=6.0|", covUndetermined("g:fromfirst"), covUndetermined("g:nobody"), "g:direct=2.0|")
	// An import of ANOTHER BOM comes after the pom's own (Maven appends
	// it): what the pom's own import answers stands, and only what it does
	// not answer is in doubt.
	covWant(t, "the profile imports another BOM", covRows(t, tree(r4import("t", "other", "1")), "pom.xml", src),
		"g:keeps=6.0|", "g:fromfirst=7.0|", covUndetermined("g:nobody"), "g:direct=2.0|")
	// A module below inherits the doubt with the import.
	files := tree(r4import("t", "first", "2"))
	files["app/pom.xml"] = hChild("root", "", "app", hDeps(r4dep("g", "fromfirst", ""), r4dep("g", "keeps", "")))
	covWant(t, "a module below the pom", covRows(t, oneBuild(files), "app/pom.xml", src), covUndetermined("g:fromfirst"), "g:keeps=6.0|")
}

// A profile whose activation is the building machine's manages an entry
// whose key is written with a reference. Maven puts a profile into its pom
// before it interpolates, so which dependency such an entry manages is
// decided by the properties of each pom that inherits it: the entry is in
// doubt for everything the half of its key that is written out could name,
// and for everything when neither half is.
func TestAnUndecidedProfilesEntryWrittenWithAReference(t *testing.T) {
	// The dependencies nothing manages are declared first: a dependency
	// with no version is reported with the worst reason of the questions
	// the pom has put so far (pomTree.settleDeps), so one declared after a
	// question that was not determined carries that reason too.
	rows := func(entry string) []string {
		return covRows(t, map[string]string{
			"pom.xml": hRoot("root", hProps("some.group", "g", "some.artifact", "keeps", "some.kind", "jar"),
				hManaged(r4dep("g", "keeps", "6.0"), r4dep("h", "other", "8.0")),
				hDeps(r4dep("h", "nobody", ""), r4dep("h", "other", ""), r4dep("g", "nobody", ""), r4dep("g", "keeps", ""), r4dep("g", "direct", "2.0")),
				hProfiles(hProfile("j", hByJDK, hManaged(entry)))),
		}, "pom.xml", nil)
	}
	// A reference in the artifact only: it can be any artifact of group g,
	// and none of group h.
	covWant(t, "the profile manages g:${some.artifact}", rows(r4dep("g", "${some.artifact}", "3.0")),
		"h:nobody=|", "h:other=8.0|", covUndetermined("g:nobody"), covUndetermined("g:keeps"), "g:direct=2.0|")
	// A reference in both halves: it can be anything.
	covWant(t, "the profile manages ${some.group}:${some.artifact}", rows(r4dep("${some.group}", "${some.artifact}", "3.0")),
		covUndetermined("h:nobody"), covUndetermined("h:other"), covUndetermined("g:nobody"), covUndetermined("g:keeps"), "g:direct=2.0|")
	// A reference in the type or the classifier.
	//
	// REPORTED: the entry's group and artifact are written out (g:keeps), so
	// the only dependencies it can manage are those of g:keeps; h:other,
	// which the pom manages at 8.0 whatever the profile does, is withheld
	// with them (pomModel.unsureEntry files every entry with a reference in
	// its type or classifier under unsureAllManaged). No wrong version is
	// stored; versions that are determined are not given.
	for what, entry := range map[string]string{
		"a type written as a property":       covKinded("g", "keeps", "3.0", "${some.kind}", ""),
		"a classifier written as a property": covKinded("g", "keeps", "3.0", "", "${some.kind}"),
	} {
		covWant(t, "the profile manages g:keeps with "+what, rows(entry),
			covUndetermined("h:nobody"), covUndetermined("h:other"), covUndetermined("g:nobody"), covUndetermined("g:keeps"), "g:direct=2.0|")
	}
	// An entry written out is in doubt for its own key alone.
	covWant(t, "the profile manages g:keeps, written out", rows(r4dep("g", "keeps", "3.0")),
		"h:nobody=|", "h:other=8.0|", "g:nobody=|", covUndetermined("g:keeps"), "g:direct=2.0|")
}

// A BOM imported at a version written with a property that a profile whose
// activation is the building machine's sets: which pom is imported is that
// machine's. It is asked of no repository, and what a BOM imported AFTER it
// manages is not the answer, because Maven consults the first one first.
func TestABomNamedWithAnUndeterminedPropertyIsNotAskedFor(t *testing.T) {
	tree := func(activation string) map[string]string {
		return oneBuild(map[string]string{
			"pom.xml": hRoot("root", hProps("bom.version", "1"),
				hManaged(r4import("t", "bom", "${bom.version}"), r4import("t", "second", "1")),
				hDeps(r4dep("g", "viabom", ""), r4dep("g", "nobody", ""), r4dep("g", "direct", "2.0")),
				hProfiles(hProfile("p", activation, hProps("bom.version", "2")))),
			"second/pom.xml": r6Bom("second", "g", "viabom", "8.0"),
		})
	}
	src := &r8Counting{}
	covWant(t, "the profile is the JDK's", covRows(t, tree(hByJDK), "pom.xml", src),
		covUndetermined("g:viabom"), covUndetermined("g:nobody"), "g:direct=2.0|")
	if len(src.asked) != 0 {
		t.Errorf("a BOM whose version is not determined was asked of the source: %q", src.asked)
	}
	// The same tree with the profile decided: the BOM is t:bom:1 (off) or
	// t:bom:2 (on), no repository has it, and the next BOM answers.
	for activation, coordinate := range map[string]string{hByPropertySet: "t:bom:1", hByPropertyUnset: "t:bom:2"} {
		src := &r8Counting{}
		covWant(t, "the profile is decided ("+activation+")", covRows(t, tree(activation), "pom.xml", src),
			"g:viabom=8.0|", "g:nobody=|"+model.VersionReasonInheritedNotFound, "g:direct=2.0|")
		if len(src.asked) != 1 || src.asked[0] != coordinate {
			t.Errorf("the profile is decided (%s): the source was asked for %q, want %s once", activation, src.asked, coordinate)
		}
	}
}

// Maven keys dependencyManagement by group, artifact, type and classifier,
// and interpolates a pom before it applies management: an entry whose type
// or classifier is written as a property, or one of a kind other than the
// jar whose group or artifact is, manages whatever its key means in the pom
// being built, and nothing of another kind.
func TestAManagedEntryWhoseKindOrKeyIsWrittenWithAReference(t *testing.T) {
	root := func(deps ...string) map[string]string {
		return map[string]string{
			"pom.xml": hRoot("root", hProps("kind", "test-jar", "plain", "jar", "art", "c", "cls", "tests", "grp", "g"),
				hManaged(covKinded("g", "a", "1.0", "${kind}", ""), covKinded("g", "b", "2.0", "${plain}", ""),
					covKinded("g", "${art}", "3.0", "test-jar", ""), covKinded("g", "d", "4.0", "", "${cls}"),
					covKinded("${grp}", "e", "5.0", "", "tests")),
				hDeps(deps...)),
		}
	}
	covWant(t, "each dependency of the kind its entry means",
		covRows(t, root(covKinded("g", "a", "", "test-jar", ""), covKinded("g", "b", "", "", ""), covKinded("g", "c", "", "test-jar", ""),
			covKinded("g", "d", "", "", "tests"), covKinded("g", "e", "", "", "tests")), "pom.xml", nil),
		"g:a=1.0|", "g:b=2.0|", "g:c=3.0|", "g:d=4.0|", "g:e=5.0|")
	// The same artifacts as another kind: no entry is for them.
	covWant(t, "each dependency of a kind its entry does not mean",
		covRows(t, root(covKinded("g", "a", "", "", ""), covKinded("g", "b", "", "test-jar", ""), covKinded("g", "c", "", "", ""),
			covKinded("g", "d", "", "", ""), covKinded("g", "e", "", "", "sources")), "pom.xml", nil),
		"g:a=|", "g:b=|", "g:c=|", "g:d=|", "g:e=|")
	// A module that sets the property otherwise is managed otherwise: the
	// entry is read in the pom being built.
	files := root()
	files["pom.xml"] = strings.Replace(files["pom.xml"], "<packaging>pom</packaging>", "<packaging>pom</packaging>"+hModules("app"), 1)
	files["app/pom.xml"] = hChild("root", "", "app", hProps("kind", "jar", "art", "z"),
		hDeps(covKinded("g", "a", "", "", ""), covKinded("g", "a", "", "test-jar", ""), covKinded("g", "z", "", "test-jar", ""), covKinded("g", "c", "", "test-jar", "")))
	covWant(t, "a module that sets the properties of the entries' keys", covRows(t, files, "app/pom.xml", nil),
		"g:a=1.0|", "g:a=|", "g:z=3.0|", "g:c=|")

	// The property of the type is one a profile whose activation is the
	// building machine's sets: g:a's entry is for the test-jar or for the
	// jar, and neither g:a is determined.
	//
	// REPORTED: the entry's group and artifact are written out, so g:a is
	// all it can manage; g:b, which the pom manages at 2.0 whatever the
	// profile does, is withheld with it. Every question put to the pom
	// consults the entries with a reference in their type or classifier
	// (pomIndex.typedDynamic is not filed by artifact), and one whose key
	// is not determined is read as able to manage anything
	// (pomContext.firstRef). No wrong version is stored.
	covWant(t, "an undecided profile sets the property of an entry's type",
		covRows(t, map[string]string{
			"pom.xml": hRoot("root", hProps("kind", "test-jar"),
				hManaged(covKinded("g", "a", "1.0", "${kind}", ""), r4dep("g", "b", "2.0")),
				hDeps(covKinded("g", "a", "", "test-jar", ""), covKinded("g", "a", "", "", ""), r4dep("g", "b", ""), r4dep("g", "direct", "2.0")),
				hProfiles(hProfile("j", hByJDK, hProps("kind", "jar")))),
		}, "pom.xml", nil),
		covUndetermined("g:a"), covUndetermined("g:a"), covUndetermined("g:b"), "g:direct=2.0|")
}

// A module whose own version is written with a property that a profile of
// it whose activation is the building machine's sets: which coordinates the
// module has is that machine's, and it is found under none.
func TestAModuleWhoseOwnCoordinatesAreNotDeterminedIsFoundUnderNone(t *testing.T) {
	tree := func(activation string) map[string]string {
		return map[string]string{
			"pom.xml":     hRoot("root", hModules("app", "bom"), hManaged(r4import("t", "bom", "1"))),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
			"bom/pom.xml": hPom("<groupId>t</groupId><artifactId>bom</artifactId><version>${bom.version}</version><packaging>pom</packaging>",
				hProps("bom.version", "1"), hManaged(r4dep("g", "b", "7.0")), hProfiles(hProfile("p", activation, hProps("bom.version", "2")))),
		}
	}
	// Decided: the module is t:bom:1 with the profile off, and the import
	// is the module; t:bom:2 with it on, and the import is no pom of the
	// build.
	covWant(t, "the profile is off", covRows(t, tree(hByPropertySet), "app/pom.xml", &r8Counting{}), "g:b=7.0|")
	covWant(t, "the profile is on", covRows(t, tree(hByPropertyUnset), "app/pom.xml", &r8Counting{}), "g:b=|"+model.VersionReasonInheritedNotFound)

	// Not determined: the module is not taken for t:bom:1, and its 7.0 is
	// not stored.
	src := &r8Counting{}
	covWant(t, "the profile is the JDK's, no repository has t:bom:1", covRows(t, tree(hByJDK), "app/pom.xml", src),
		"g:b=|"+model.VersionReasonInheritedNotFound)
	if len(src.asked) != 1 || src.asked[0] != "t:bom:1" {
		t.Errorf("the source was asked for %q, want t:bom:1 once", src.asked)
	}
	// REPORTED: where the profile is off, Maven's build has the module as
	// t:bom:1 and takes the import from the build, g:b at 7.0; where it is
	// on, the import is the repository's t:bom:1. Which of the two is the
	// building machine's, so by the rule of pom_profiles.go g:b is not
	// determined. The reader asks a repository as if the module were known
	// NOT to be t:bom:1: when one has the pom, its version is stored with
	// no reason (5.0 here, where a machine with the profile off builds with
	// 7.0); when none has, the reason stored is "not found" and not
	// "profile not determined".
	published := outcomeSource{outcome: RemoteNotFound, has: map[string]*RemotePom{
		"t:bom:1": {Group: "t", Artifact: "bom", Version: "1", Managed: []RemoteManaged{{Group: "g", Artifact: "b", Version: "5.0"}}},
	}}
	covWant(t, "the profile is the JDK's, a repository has t:bom:1", covRows(t, tree(hByJDK), "app/pom.xml", published), "g:b=5.0|")

	// What the index holds, which no row of these trees shows (leaving the
	// module out, and filing it under a coordinate made with the mark of a
	// value that is not determined, give the same rows: no question is put
	// with such a coordinate): no coordinate of the index holds the mark,
	// and the module is under none.
	root := writeTree(t, tree(hByJDK))
	pt := newPomTree(root, nil)
	pt.indexTree()
	for key, paths := range pt.byCoord {
		if pomUnsure(key) || strings.ContainsRune(key, 0) {
			t.Errorf("the index holds a coordinate that is not determined: %q", key)
		}
		for _, p := range paths {
			if p == filepath.Join(root, "bom", "pom.xml") {
				t.Errorf("the module whose version is not determined is indexed under %q", key)
			}
		}
	}
	if len(pt.byCoord["t:root:1"]) != 1 || len(pt.byCoord["t:app:1"]) != 1 {
		t.Errorf("the poms whose coordinates are written out: %v; want t:root:1 and t:app:1 once each", pt.byCoord)
	}
}

// A dependency declared with a version written as a property that the pom
// itself does not set, and that a profile of its PARENT whose activation is
// the building machine's sets: Maven gives it the parent's own value or the
// profile's, by the machine. The file's own reader leaves the reference as
// written (it does not read the parent); the tree's withholds the version.
func TestADeclaredVersionAParentsUndecidedProfileSets(t *testing.T) {
	tree := func(activation, own string) map[string]string {
		return map[string]string{
			"pom.xml": hRoot("root", hModules("app"), hProps("v", "1.0", "w", "5.0"),
				hProfiles(hProfile("p", activation, hProps("v", "2.0")))),
			"app/pom.xml": hChild("root", "", "app", own,
				hDeps(r4dep("g", "x", "${v}"), r4dep("g", "y", "${w}"), r4dep("g", "z", "3.0"))),
		}
	}
	root := writeTree(t, tree(hByJDK, ""))
	got := NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{})
	if got.Failure != nil {
		t.Fatal(got.Failure)
	}
	if len(got.Deps) != 3 {
		t.Fatalf("rows %+v, want three", got.Deps)
	}
	if d := got.Deps[0]; d.Name != "g:x" || d.Version != "" || d.Requirement != "g:x:" || d.VersionReason != model.VersionReasonProfileNotDetermined {
		t.Errorf("g:x at ${v}, which the parent's JDK profile sets: version %q, requirement %q, reason %q; want it withheld as not determined, with nothing after the name",
			d.Version, d.Requirement, d.VersionReason)
	}
	// What the profile does not set keeps the parent's value.
	if d := got.Deps[1]; d.Version != "5.0" || d.Requirement != "g:y:5.0" || d.VersionReason != "" {
		t.Errorf("g:y at ${w}, which only the parent's own properties set: version %q, requirement %q, reason %q; want 5.0", d.Version, d.Requirement, d.VersionReason)
	}
	covWant(t, "the parent's profile is the JDK's", covRowsIn(t, root, "app/pom.xml", nil), covUndetermined("g:x"), "g:y=5.0|", "g:z=3.0|")
	// Decided, or set by the module itself, the version is a version.
	covWant(t, "the parent's profile is off", covRows(t, tree(hByPropertySet, ""), "app/pom.xml", nil), "g:x=1.0|", "g:y=5.0|", "g:z=3.0|")
	covWant(t, "the parent's profile is on", covRows(t, tree(hByPropertyUnset, ""), "app/pom.xml", nil), "g:x=2.0|", "g:y=5.0|", "g:z=3.0|")
	covWant(t, "the module sets the property itself", covRows(t, tree(hByJDK, hProps("v", "4.5")), "app/pom.xml", nil), "g:x=4.5|", "g:y=5.0|", "g:z=3.0|")
}

// A fetched pom has no modules that are of this clone and no profile that
// is decided here: modulesOf answers with what the model holds and applies
// no profile to it.
//
// This one calls the function itself. No tree reaches the line: modulesOf
// is asked only for the poms of pomTree.pomFiles, which are files of the
// clone read by pomTree.model, and the path of such a model is the file's;
// a fetched pom's model (RemotePom.modelOf, path "remote:...") is in a
// chain and never in that list. And the model of a fetched pom holds no
// module and no profile (modelOf sets neither), so for every model the
// reader makes the line answers as the one after it would. Only a model
// made by hand, as here, tells them apart.
func TestAFetchedPomHasNoModulesOfTheClone(t *testing.T) {
	tree := newPomTree(t.TempDir(), nil)
	fetched := (&RemotePom{Group: "t", Artifact: "parent", Version: "1"}).modelOf("t:parent:1")
	if !strings.HasPrefix(fetched.path, "remote:") {
		t.Fatalf("a fetched pom's model is at %q, want a path that begins remote:", fetched.path)
	}
	if got := tree.modulesOf(fetched); len(got) != 0 {
		t.Errorf("a fetched pom names the modules %q; want none", got)
	}
	// By hand: a model at a fetched pom's path with a module of its own and
	// a default profile that adds one. The profile is not applied.
	byHand := &pomModel{path: fetched.path, modules: []string{"own"},
		profiles: []pomProfile{{modules: []string{"profiled"}}}, activations: []pomActivation{{byDefault: true}}}
	if got := strings.Join(tree.modulesOf(byHand), " "); got != "own" {
		t.Errorf("the modules of a model at a fetched pom's path: %q; want its own alone, no profile applied", got)
	}
	// The same model as a pom of the clone has the profile's module too.
	byHand.path = filepath.Join(tree.root, "pom.xml")
	if got := strings.Join(tree.modulesOf(byHand), " "); got != "own profiled" {
		t.Errorf("the modules of the same model as a pom of the clone: %q; want its own and its default profile's", got)
	}
}
