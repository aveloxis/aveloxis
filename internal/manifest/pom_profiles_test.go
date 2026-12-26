// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// 0.29.277: which profiles of a pom are part of the default build
// (pom_profiles.go). The rules are the ones the build-tool harness saw Maven
// 3.10.0 follow (build_tools_maven_test.go); these tests pin the reader to
// them with no tool, in every run of the package.

// The states of one pom's profiles: a default profile is off when another
// profile of the pom is active, on beside one that is not, and not
// determined beside one whose activation is the machine's.
func TestAPomsProfilesAreDecidedTogether(t *testing.T) {
	byDefault := pomActivation{byDefault: true}
	held := pomActivation{hasProperty: true, propName: "!x"}
	notHeld := pomActivation{hasProperty: true, propName: "x"}
	machine := pomActivation{machine: true}
	with := func(a pomActivation, more pomActivation) pomActivation {
		a.byDefault = a.byDefault || more.byDefault
		a.machine = a.machine || more.machine
		if more.hasProperty {
			a.hasProperty, a.propName, a.propValue = true, more.propName, more.propValue
		}
		return a
	}
	const off, on, unsure = pomProfileOff, pomProfileOn, pomProfileUnsure
	for name, c := range map[string]struct {
		acts []pomActivation
		want []pomProfileState
	}{
		"a default profile alone":                                 {[]pomActivation{byDefault}, []pomProfileState{on}},
		"two default profiles":                                    {[]pomActivation{byDefault, byDefault}, []pomProfileState{on, on}},
		"a default profile beside an active one":                  {[]pomActivation{byDefault, held}, []pomProfileState{off, on}},
		"a default profile beside one that is not active":         {[]pomActivation{byDefault, notHeld}, []pomProfileState{on, off}},
		"a default profile beside one with no activation":         {[]pomActivation{byDefault, {}}, []pomProfileState{on, off}},
		"a default profile beside the machine's":                  {[]pomActivation{byDefault, machine}, []pomProfileState{unsure, unsure}},
		"two default profiles beside an active one":               {[]pomActivation{byDefault, held, byDefault}, []pomProfileState{off, on, off}},
		"default and its own activator holds":                     {[]pomActivation{with(byDefault, held)}, []pomProfileState{on}},
		"default and its own activator does not hold":             {[]pomActivation{with(byDefault, notHeld)}, []pomProfileState{on}},
		"default and its own activator holds, beside a default":   {[]pomActivation{with(byDefault, held), byDefault}, []pomProfileState{on, off}},
		"default and its own activator fails, beside a default":   {[]pomActivation{with(byDefault, notHeld), byDefault}, []pomProfileState{on, on}},
		"default and the machine's activator, alone":              {[]pomActivation{with(byDefault, machine)}, []pomProfileState{on}},
		"default and the machine's activator, beside a default":   {[]pomActivation{with(byDefault, machine), byDefault}, []pomProfileState{on, unsure}},
		"default and the machine's activator, beside an active":   {[]pomActivation{with(byDefault, machine), held}, []pomProfileState{unsure, on}},
		"the machine's, alone":                                    {[]pomActivation{machine}, []pomProfileState{unsure}},
		"the machine's and an activator that does not hold":       {[]pomActivation{with(machine, notHeld)}, []pomProfileState{off}},
		"the machine's and an activator that holds":               {[]pomActivation{with(machine, held)}, []pomProfileState{unsure}},
		"a default beside the machine's with a failing activator": {[]pomActivation{byDefault, with(machine, notHeld)}, []pomProfileState{on, off}},
		"no profiles": {nil, nil},
	} {
		got := pomProfileStates(c.acts, pomProfileEnv{})
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: states %v, want %v", name, got, c.want)
		}
	}
}

// A <property> activation in a build that is given no property, as Maven's
// PropertyProfileActivator answers with the property unset; and a property
// the machine sets, which is not known.
func TestAPropertyActivationWithNoPropertyGiven(t *testing.T) {
	for _, c := range []struct {
		name, value string
		want        pomTruth
	}{
		{"x", "", pomFalse},
		{"!x", "", pomTrue},
		{"x", "v", pomFalse},
		{"x", "!v", pomTrue},
		{"!x", "v", pomFalse}, // with a value the name's "!" decides nothing
		{"!x", "!v", pomTrue},
		{"", "", pomFalse},
		{"!", "", pomFalse},
		{"env.CI", "", pomUnknown},
		{"!env.CI", "", pomUnknown},
		{"java.version", "", pomUnknown},
		{"os.name", "Linux", pomUnknown},
		{"user.name", "", pomUnknown},
		{"maven.test.skip", "", pomUnknown},
		{"packaging", "jar", pomUnknown},
		{"javaVersion", "", pomFalse}, // "java." is the prefix, not "java"
	} {
		a := pomActivation{hasProperty: true, propName: c.name, propValue: c.value}
		if got := a.property(); got != c.want {
			t.Errorf("<property><name>%s</name><value>%s</value>: %v, want %v", c.name, c.value, got, c.want)
		}
	}
}

// A <file> activation is decided from the clone, in the directory of the pom
// being built, and from nothing else: a path that leaves the clone, an
// absolute one, one behind a symbolic link and one written with a reference
// that is not read are the building machine's, and are never looked at.
func TestAFileActivationIsDecidedFromTheCloneAlone(t *testing.T) {
	outer := t.TempDir()
	root := filepath.Join(outer, "clone")
	for rel, body := range map[string]string{
		"clone/pom.xml":         "x",
		"clone/app/pom.xml":     "x",
		"clone/app/marker.txt":  "x",
		"clone/app/src/keep":    "x",
		"clone/appsrc/keep.txt": "x",
		// OUTSIDE the clone: it is there, and must never be found.
		"outside.txt":       "x",
		"secrets/token.txt": "x",
	} {
		p := filepath.Join(outer, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// Links committed to the clone: to a directory outside it, to a file
	// outside it, and to a file inside it.
	for name, target := range map[string]string{
		"app/way-out":   filepath.Join(outer, "secrets"),
		"app/out.txt":   filepath.Join(outer, "outside.txt"),
		"app/alias.txt": "marker.txt",
	} {
		if err := os.Symlink(target, filepath.Join(root, filepath.FromSlash(name))); err != nil {
			t.Fatal(err)
		}
	}
	env := pomProfileEnv{root: root, dir: filepath.Join(root, "app")}
	type answer struct{ exists, known bool }
	yes, no, unknown := answer{true, true}, answer{false, true}, answer{false, false}
	for path, want := range map[string]answer{
		"marker.txt":                        yes,
		"pom.xml":                           yes,
		"src":                               yes, // a directory is there too
		"src/keep":                          yes,
		`src\keep`:                          yes, // either separator
		"nope.txt":                          no,
		"marker.txt/below":                  no, // a file has nothing below it
		"nope/deeper/still.txt":             no,
		"../pom.xml":                        yes, // up, and still in the clone
		"../app/marker.txt":                 yes,
		"..":                                yes, // the clone's root itself
		"${basedir}/marker.txt":             yes,
		"${project.basedir}/marker.txt":     yes,
		"${basedir}":                        yes,
		"${basedir}/nope.txt":               no,
		"${project.basedir}src/keep.txt":    yes, // the text after the directory's name: clone/appsrc/keep.txt
		"${project.basedir}/../pom.xml":     yes,
		"${pom.basedir}/marker.txt":         unknown, // Maven does not read it; nor does this
		"${user.home}/.m2/settings.xml":     unknown,
		"${env.HOME}/x":                     unknown,
		"src/${basedir}/keep":               unknown,
		"../../outside.txt":                 unknown, // it IS there, outside the clone
		"../../secrets/token.txt":           unknown,
		"${basedir}/../../outside.txt":      unknown,
		"../..":                             unknown,
		filepath.Join(outer, "outside.txt"): unknown, // absolute
		"/etc/hosts":                        unknown,
		"way-out/token.txt":                 unknown, // through a link that leaves the clone
		"way-out":                           unknown,
		"out.txt":                           unknown,
		"alias.txt":                         unknown, // a link is never followed, wherever it leads
		"with\x00nul":                       unknown,
	} {
		exists, known := env.exists(path)
		if (answer{exists, known}) != want {
			t.Errorf("%q: exists %v, known %v; want %v", path, exists, known, want)
		}
	}
	// With no clone (a pom read by itself) nothing is looked for.
	if _, known := (pomProfileEnv{}).exists("marker.txt"); known {
		t.Error("a pom read with no clone around it: a file's existence was decided")
	}
	// <exists> is the one asked when both are written; an empty path
	// activates nothing.
	for _, c := range []struct {
		exists, missing string
		want            pomTruth
	}{
		{"marker.txt", "", pomTrue},
		{"nope.txt", "", pomFalse},
		{"", "nope.txt", pomTrue},
		{"", "marker.txt", pomFalse},
		{"marker.txt", "marker.txt", pomTrue},
		{"nope.txt", "nope.txt", pomFalse},
		{"", "", pomFalse},
		{"../../outside.txt", "", pomUnknown},
		{"", "../../outside.txt", pomUnknown},
	} {
		a := pomActivation{hasFile: true, fileExists: c.exists, fileMiss: c.missing}
		if got := a.file(env); got != c.want {
			t.Errorf("<file><exists>%s</exists><missing>%s</missing>: %v, want %v", c.exists, c.missing, got, c.want)
		}
	}
}

// The reader's answers for the trees the harness runs Maven over, each as
// Maven 3.10.0 gave it there, with no tool: the cases of the harness that
// 0.29.277 changed the reader for.
func TestTheReaderAnswersForProfilesAsMavenDid(t *testing.T) {
	want := map[string]string{
		// A default profile is off beside an active profile of its pom.
		"a default profile beside a profile a file activates":           "1.2.3",
		"a default profile beside a profile a missing file activates":   "1.2.3",
		"a default profile beside a profile !property activates":        "1.2.3",
		"a default profile beside a profile nothing activates":          "9.9.9",
		"a switched-off default profile's managed entry is not applied": "1.2.3",
		// Per pom: the child's active profile leaves the parent's default on.
		"a parent's default profile and a child's active profile":                    "9.9.9",
		"two default profiles set one property":                                      "9.9.9",
		"a default profile whose own activator does not hold is still on by default": "9.9.9",
		"a default profile whose own activator holds switches the other default off": "1.2.3",
		"an empty activation element activates nothing and switches nothing off":     "9.9.9",
		// Activation that is decided here.
		"a profile !property activates sets a property":                                "9.9.9",
		"a profile a property's value activates, the property not set":                 "9.9.9",
		"a profile nothing activates sets a property":                                  "1.2.3",
		"a profile a file activates sets a property":                                   "9.9.9",
		"a property activation: !name with a value":                                    "1.2.3",
		"a property activation: !name with a !value":                                   "9.9.9",
		"a property activation: a name with a value":                                   "1.2.3",
		"a property activation: a property the pom itself sets does not count":         "1.2.3",
		"two activators, one of which does not hold":                                   "1.2.3",
		"two activators that both hold":                                                "9.9.9",
		"two active profiles set one property: the later one's stands":                 "9.9.9",
		"a child's active profile sets a property over the parent's default profile's": "7.7.7",
		// Decided since the stages (0.29.29x), as Maven 3.10.0 answered each
		// (cases 045, 052, 053 and 058 of testdata/maven_corpus/s1-builder): a
		// path is interpolated with the properties of the pom that holds the
		// profile, a reference nothing sets stays in it as written (and so
		// does ${pom.basedir}, which Maven does not read), and java.version
		// is a property every JVM sets.
		"a property activation: a property the JVM sets":                           "9.9.9",
		"a file activation written with a property nothing sets":                   "9.9.9",
		"a file activation written with a property of the pom":                     "9.9.9",
		"a file activation written with ${pom.basedir}, which Maven does not read": "1.2.3",
		// Where a file is looked for.
		"a parent's profile, activated by a file only the module has":                         "9.9.9",
		"a parent's profile, activated by a file only the parent's directory has":             "1.2.3",
		"a parent's profile, activated by a file missing from the module that the parent has": "9.9.9",
		"a file activation written with ${basedir}":                                           "9.9.9",
		"a file activation written with ${project.basedir}":                                   "9.9.9",
		"a file activation written with ${project.basedir} and no separator after it":         "1.2.3",
		"a file activation that names a directory":                                            "9.9.9",
		"a file activation written with a backslash":                                          "9.9.9",
		"a file activation that goes up and comes back into the tree":                         "9.9.9",
		"a file activation with exists and missing: exists is the one asked":                  "9.9.9",
		"a file activation with exists and missing: missing is not asked":                     "1.2.3",
		"a file activation with an empty path":                                                "1.2.3",
		// Activation that is the building machine's: withheld, with the reason.
		// Decided since review 15a, F8: <jdk>[1.8,) holds on every JDK that
		// runs Maven 3.10.0.
		"a default profile beside a profile the JDK activates": "1.2.3",
		"a profile the JDK activates sets a property":          "9.9.9",
		// No <os> family is decided (0.30.4): one outside Maven's eleven
		// names is matched as a part of the machine's os.name, so it is
		// the building machine's as the eleven are. The tool's 1.2.3 here
		// is this machine's answer (the case's family is in no name).
		"an os activation that no machine meets":                                        answerWithheldPrefix + model.VersionReasonProfileNotDetermined,
		"a default profile that is switched off declares the dependency with a version": "1.2.3 + 2.0",
		// A profile that is on declares what the pom declares.
		"the pom and a default profile both declare a version":                               "2.0",
		"the pom and a profile a file activates both declare a version":                      "2.0",
		"a default profile declares a version for a dependency the pom leaves to management": "2.0 + " + answerWithheldPrefix + model.VersionReasonProfileManaged,
		// Management is keyed by type and classifier.
		"a managed jar does not manage the test-jar":                       answerNoVersion,
		"a managed test-jar manages the test-jar":                          "1.2.3",
		"a managed test-jar does not manage the jar":                       answerNoVersion,
		"a managed jar does not manage a dependency with a classifier":     answerNoVersion,
		"a managed entry with a classifier manages the dependency with it": "1.2.3",
		"a dependency of type jar written out is the managed jar":          "1.2.3",
	}
	// The modules of the build (0.29.277).
	want["a default profile's modules hold the imported BOM"] = "7.0"
	want["a module's pom is not named pom.xml: the imported BOM"] = "7.0"
	want["a parent's pom is not named pom.xml"] = "1.2.3"
	seen := map[string]bool{}
	for _, c := range mavenToolCases() {
		w, pinned := want[c.name]
		if !pinned {
			continue
		}
		seen[c.name] = true
		root := writeToolTree(t, c.files, nil)
		if got := readerAnswer(t, root, c.subjects[0]); got != w {
			t.Errorf("%s: %s %s is %q, want %q", c.name, c.subjects[0].manifest, c.subjects[0].dep, got, w)
		}
	}
	for name := range want {
		if !seen[name] {
			t.Errorf("no case of the harness is named %q: this test pins nothing for it", name)
		}
	}
}

// What is not determined is exactly what the profile would change: a
// property it sets, an entry it manages, what its import could answer. What
// it cannot change keeps its version.
func TestOnlyWhatAnUndecidedProfileWouldChangeIsWithheld(t *testing.T) {
	byJDK := "<jdk>[17,)</jdk>"
	files := oneBuild(map[string]string{
		"pom.xml": hRoot("root", hProps("a.version", "1.0", "same.version", "4.0", "untouched.version", "5.0"),
			hManaged(r4dep("g", "byprop", "${a.version}"), r4dep("g", "same", "${same.version}"), r4dep("g", "untouched", "${untouched.version}"),
				r4dep("g", "entry", "1.0"), r4dep("g", "keeps", "6.0"), r4import("t", "first", "1")),
			hDeps(r4dep("g", "byprop", ""), r4dep("g", "same", ""), r4dep("g", "untouched", ""), r4dep("g", "entry", ""), r4dep("g", "keeps", ""),
				r4dep("g", "fromfirst", ""), r4dep("g", "fromsecond", ""), r4dep("g", "direct", "${a.version}"), r4dep("g", "thing", ""), r4dep("g", "nobody", "")),
			hProfiles(hProfile("j", byJDK, hProps("a.version", "2.0", "same.version", "4.0", "some.group", "g"),
				hManaged(r4dep("g", "entry", "2.0"), r4dep("${some.group}", "thing", "3.0"), r4import("t", "second", "1"))))),
		"first/pom.xml":  r6Bom("first", "g", "fromfirst", "7.0"),
		"second/pom.xml": r6Bom("second", "g", "fromsecond", "8.0", "g", "fromfirst", "9.0"),
	})
	got := r6Versions(t, files, "pom.xml", &r8Counting{})
	for dep, want := range map[string][2]string{
		"g:byprop":     {"", model.VersionReasonProfileNotDetermined}, // 1.0 or the profile's 2.0
		"g:direct":     {"", model.VersionReasonProfileNotDetermined}, // the pom's own ${a.version}
		"g:entry":      {"", model.VersionReasonProfileNotDetermined}, // the profile manages it
		"g:thing":      {"", model.VersionReasonProfileNotDetermined}, // its entry is filed under the artifact
		"g:fromsecond": {"", model.VersionReasonProfileNotDetermined}, // only the profile's import has it
		"g:nobody":     {"", model.VersionReasonProfileNotDetermined}, // the profile's import may have it
		"g:same":       {"4.0", ""},                                   // the same value either way
		"g:untouched":  {"5.0", ""},
		"g:keeps":      {"6.0", ""},
		"g:fromfirst":  {"7.0", ""}, // the pom's own import answers before the profile's
	} {
		if d := got[dep]; d.Version != want[0] || d.VersionReason != want[1] {
			t.Errorf("%s: version %q, reason %q; want %q, %q", dep, d.Version, d.VersionReason, want[0], want[1])
		}
	}
	// A module below inherits the doubt with the property, and its own
	// property takes it away.
	module := func(own string) map[string]model.LibyearDep {
		files := map[string]string{
			"pom.xml":     hManagedTree(hProfiles(hProfile("j", byJDK, hNineSet)))["pom.xml"],
			"app/pom.xml": hChild("root", "", "app", own, hDeps(r4dep("g", "m", ""))),
		}
		return r6Versions(t, files, "app/pom.xml", &r8Counting{})
	}
	if d := module("")["g:m"]; d.Version != "" || d.VersionReason != model.VersionReasonProfileNotDetermined {
		t.Errorf("a module below a parent whose JDK profile sets the property: %q (%s), want it withheld", d.Version, d.VersionReason)
	}
	if d := module(hProps("lib.version", "4.5.6"))["g:m"]; d.Version != "4.5.6" || d.VersionReason != "" {
		t.Errorf("a module that sets the property itself: %q (%s), want its own 4.5.6", d.Version, d.VersionReason)
	}
}

// No value made with a property that is not determined leaves the reader: a
// version is withheld, a coordinate names nothing, a BOM named with one is
// not asked for.
func TestNoUndeterminedValueIsStoredOrAskedFor(t *testing.T) {
	byJDK := "<jdk>[17,)</jdk>"
	src := &r8Counting{}
	root := writeTree(t, map[string]string{
		"pom.xml": hRoot("root", hProps("bom.version", "1", "art", "lib"),
			hManaged(r4import("t", "bom", "${bom.version}"), r4dep("g", "${art}", "3.0")),
			hDeps(r4dep("g", "viabom", ""), r4dep("g", "${art}", "1.0"), r4dep("g", "lib", ""), r4dep("g", "plain", "2.0")),
			hProfiles(hProfile("j", byJDK, hProps("bom.version", "2", "art", "other")))),
	})
	w := NewWalk(root, nil)
	w.SetPomSource(src)
	got := w.Read(filepath.Join(root, "pom.xml"), Options{})
	if got.Failure != nil {
		t.Fatal(got.Failure)
	}
	rows := map[string]model.LibyearDep{}
	for _, d := range got.Deps {
		for _, text := range []string{d.Name, d.Version, d.Requirement} {
			if strings.ContainsRune(text, 0) {
				t.Errorf("a row holds the mark of a value that is not determined: %q", text)
			}
		}
		if !d.ManagedEntry {
			rows[d.Name] = d
		}
	}
	if d := rows["g:viabom"]; d.Version != "" || d.VersionReason != model.VersionReasonProfileNotDetermined {
		t.Errorf("g:viabom, behind a BOM whose version the profile may set: %q (%s), want it withheld", d.Version, d.VersionReason)
	}
	// g:lib: the pom's entry is for g:${art}, which is lib or other.
	if d := rows["g:lib"]; d.Version != "" || d.VersionReason != model.VersionReasonProfileNotDetermined {
		t.Errorf("g:lib, managed under a key the profile may change: %q (%s), want it withheld", d.Version, d.VersionReason)
	}
	if d := rows["g:plain"]; d.Version != "2.0" {
		t.Errorf("g:plain: %q, want its own 2.0", d.Version)
	}
	for _, asked := range src.asked {
		if strings.ContainsRune(asked, 0) {
			t.Errorf("a coordinate that is not determined was asked of the source: %q", asked)
		}
	}
}

// The file's own reader and the tree's decide a pom's profiles alike, and
// the file's reader alone (no clone) does not decide a <file>.
func TestBothPomReadersDecideProfilesAlike(t *testing.T) {
	pom := func(activation string) string {
		return hPom(hID("app"), hProps("v", "1.0"), hDeps(r4dep("g", "x", "${v}")),
			hProfiles(hProfile("p", activation, hProps("v", "2.0"))))
	}
	for name, c := range map[string]struct{ activation, alone, inClone string }{
		"active by default":            {hByDefault, "2.0", "2.0"},
		"a property that is not set":   {hByPropertyUnset, "2.0", "2.0"},
		"a property that would be set": {hByPropertySet, "1.0", "1.0"},
		"a file of the clone":          {hByFileExists, "", "2.0"},
		"a file that is not there":     {hFile("exists", "nope.txt"), "", "1.0"},
		"the JDK":                      {hByMachine, "", ""},
	} {
		alone := ParsePomXMLVersions(pom(c.activation))
		if len(alone) != 1 || alone[0].Version != c.alone || (c.alone == "") != (alone[0].VersionReason == model.VersionReasonProfileNotDetermined) {
			t.Errorf("%s, the file alone: %+v; want version %q", name, alone, c.alone)
		}
		d := r6Versions(t, map[string]string{"pom.xml": pom(c.activation)}, "pom.xml", nil)["g:x"]
		if d.Version != c.inClone || (c.inClone == "") != (d.VersionReason == model.VersionReasonProfileNotDetermined) {
			t.Errorf("%s, in its clone: %q (%s); want version %q", name, d.Version, d.VersionReason, c.inClone)
		}
	}
}

// What a profile that is ON declares replaces the pom's own declaration
// WITH a version of the same group, artifact, type and classifier, and of
// nothing else.
func TestAnActiveProfilesDeclarationReplacesThePomsOwn(t *testing.T) {
	rows := func(own, profile, activation string) string {
		pom := hPom(hID("app"), hDeps(own), hProfiles(hProfile("p", activation, hDeps(profile))))
		var out []string
		for _, d := range ParsePomXMLVersions(pom) {
			out = append(out, d.Name+"@"+d.Version)
		}
		return strings.Join(out, " ")
	}
	for name, c := range map[string]struct{ own, profile, activation, want string }{
		"on by default":                    {r4dep("g", "m", "1.0"), r4dep("g", "m", "2.0"), hByDefault, "g:m@2.0"},
		"on by a property that is not set": {r4dep("g", "m", "1.0"), r4dep("g", "m", "2.0"), hByPropertyUnset, "g:m@2.0"},
		"the profile's with no version":    {r4dep("g", "m", "1.0"), r4dep("g", "m", ""), hByDefault, "g:m@"},
		"off":                              {r4dep("g", "m", "1.0"), r4dep("g", "m", "2.0"), hByPropertySet, "g:m@1.0 g:m@2.0"},
		// A profile of the machine declares it at ANOTHER version: on a
		// machine where the profile is on, Maven's is the profile's (case
		// 074 of s1-builder: 2.0 here), so the pom's own is withheld. Until
		// the stages it was stored as 1.0.
		"not determined":                   {r4dep("g", "m", "1.0"), r4dep("g", "m", "2.0"), hByMachine, "g:m@ g:m@2.0"},
		"not determined, the same version": {r4dep("g", "m", "2.0"), r4dep("g", "m", "2.0"), hByMachine, "g:m@2.0 g:m@2.0"},
		"another artifact":                 {r4dep("g", "n", "1.0"), r4dep("g", "m", "2.0"), hByDefault, "g:n@1.0 g:m@2.0"},
		"another type":                     {hTyped("test-jar", "", "1.0"), r4dep("g", "m", "2.0"), hByDefault, "g:m@1.0 g:m@2.0"},
		"the same type":                    {hTyped("test-jar", "", "1.0"), hTyped("test-jar", "", "2.0"), hByDefault, "g:m@2.0"},
		"another classifier":               {hTyped("", "tests", "1.0"), r4dep("g", "m", "2.0"), hByDefault, "g:m@1.0 g:m@2.0"},
		"the pom's own with no version":    {r4dep("g", "m", ""), r4dep("g", "m", "2.0"), hByDefault, "g:m@ g:m@2.0"},
		"the pom's own in a property":      {r4dep("g", "m", "${unset}"), r4dep("g", "m", "2.0"), hByDefault, "g:m@2.0"},
		"two of the pom's own, one named":  {r4dep("g", "m", "1.0") + r4dep("g", "n", "3.0"), r4dep("g", "m", "2.0"), hByDefault, "g:n@3.0 g:m@2.0"},
	} {
		if got := rows(c.own, c.profile, c.activation); got != c.want {
			t.Errorf("%s: rows %q, want %q", name, got, c.want)
		}
	}
	// A managed entry, and a plugin's own dependency, are not declarations
	// of the pom and replace nothing.
	pom := hPom(hID("app"), hDeps(r4dep("g", "m", "1.0")),
		hProfiles(hProfile("p", hByDefault, hManaged(r4dep("g", "m", "2.0")),
			"<build><plugins><plugin><artifactId>p</artifactId><dependencies>"+r4dep("g", "m", "3.0")+"</dependencies></plugin></plugins></build>")))
	var versions []string
	for _, d := range ParsePomXMLVersions(pom) {
		versions = append(versions, d.Version)
	}
	if got := strings.Join(versions, " "); got != "1.0 2.0 3.0" {
		t.Errorf("a default profile that manages g:m and has a plugin that depends on it: versions %q, want the pom's own 1.0 kept beside them", got)
	}
}

// One model is made for each way a pom's profiles come out, and shared: the
// modules of a reactor do not each hold a copy of their parent's.
func TestAPomsProfilesAreAppliedOncePerOutcome(t *testing.T) {
	files := map[string]string{
		"pom.xml": hRoot("root", hModules("a", "b", "c"), hProps("lib.version", "1.2.3"), hManaged(r4dep("g", "m", "${lib.version}")),
			hProfiles(hProfile("f", hFile("exists", "marker.txt"), hNineSet))),
		"a/pom.xml":    hChild("root", "", "a", hDeps(r4dep("g", "m", ""))),
		"b/pom.xml":    hChild("root", "", "b", hDeps(r4dep("g", "m", ""))),
		"c/pom.xml":    hChild("root", "", "c", hDeps(r4dep("g", "m", ""))),
		"c/marker.txt": "x",
	}
	root := writeTree(t, files)
	tree := newPomTree(root, nil)
	parentOf := func(module string) *mvnInjected {
		return effectiveForTest(tree, tree.model(filepath.Join(root, module, "pom.xml"))).layers[1]
	}
	a, b, c := parentOf("a"), parentOf("b"), parentOf("c")
	if a != b {
		t.Error("two modules for which the parent's profiles come out alike hold two copies of the parent")
	}
	forC, _ := c.property("lib.version")
	forA, _ := a.property("lib.version")
	if a == c || forC != "9.9.9" || forA != "1.2.3" {
		t.Errorf("the module with the marker file: the parent's lib.version is %q for it and %q for the others; want 9.9.9 and 1.2.3", forC, forA)
	}
	if got := len(tree.model(filepath.Join(root, "pom.xml")).injected); got != 2 {
		t.Errorf("the parent is held %d ways; want 2, one for each outcome of its profile", got)
	}
	// A pom whose profiles do not depend on the directory is decided once.
	plain := decodeForTest(t, hRoot("root", hProfiles(hProfile("d", hByDefault, hNineSet))))
	applied := func(m *pomModel, dir string) *pomModel {
		return injectProfiles(m, tree.profileStates(tree.builds.at(root), m, mvnRoleBuild, dir)).m
	}
	if first := applied(plain, root); first != applied(plain, filepath.Join(root, "a")) || len(plain.injected) != 1 {
		t.Error("a pom with no <file> activation was decided again for another directory")
	}
	// A pom with no profile is itself.
	none := decodeForTest(t, hRoot("root"))
	if applied(none, root) != none {
		t.Error("a pom with no profile was copied")
	}
}

// effectiveForTest is the effective model of a pom of the clone, in the
// build it is part of.
func effectiveForTest(tree *pomTree, m *pomModel) *mvnEffective {
	return tree.effective(m, mvnRoleBuild, tree.buildOfPom(m))
}

// decodeForTest is a pom's text as the tree's reader decodes it.
func decodeForTest(t *testing.T, content string) *pomModel {
	t.Helper()
	m, err := decodePom(content, "")
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// A fetched pom is read as it has been since 0.29.216: its default profiles
// are applied and no other, whatever stands beside them. Its extract has no
// way to say "not determined", and no directory to look for a file in.
func TestAFetchedPomsProfilesAreReadAsBefore(t *testing.T) {
	pom := hRoot("published", hProps("v", "1.0"),
		hProfiles(hProfile("d", hByDefault, hProps("v", "2.0")), hProfile("n", hByPropertyUnset, hProps("w", "3.0")), hProfile("j", hByMachine, hProps("x", "4.0"))))
	got, err := ParseRemotePom(pom)
	if err != nil {
		t.Fatal(err)
	}
	if got.Properties["v"] != "2.0" || got.Properties["w"] != "" || got.Properties["x"] != "" {
		t.Errorf("a fetched pom's properties: %v; want the default profile's v=2.0 and nothing of the others", got.Properties)
	}
	for name, value := range got.Properties {
		if strings.ContainsRune(name+value, 0) {
			t.Errorf("a fetched pom's extract holds the mark of a value that is not determined: %q=%q", name, value)
		}
	}
}

// A fetched pom's extract carries the type and classifier of its managed
// entries, so that a BOM's test-jar entry does not manage the jar; an
// extract stored before 0.29.277 has neither and reads as it did.
func TestAFetchedPomsManagedEntriesKeepTheirKind(t *testing.T) {
	got, err := ParseRemotePom(hRoot("bom", hManaged(hTyped("test-jar", "", "1.0"), hTyped("", "tests", "2.0"), hTyped("jar", "", "3.0"), r4import("t", "other", "1"))))
	if err != nil {
		t.Fatal(err)
	}
	want := []RemoteManaged{
		{Group: "g", Artifact: "m", Version: "1.0", Type: "test-jar"},
		{Group: "g", Artifact: "m", Version: "2.0", Classifier: "tests"},
		{Group: "g", Artifact: "m", Version: "3.0"},
		{Group: "t", Artifact: "other", Version: "1", Import: true},
	}
	if len(got.Managed) != len(want) {
		t.Fatalf("managed entries %+v, want %+v", got.Managed, want)
	}
	for i := range want {
		if got.Managed[i] != want[i] {
			t.Errorf("entry %d: %+v, want %+v", i, got.Managed[i], want[i])
		}
	}
	// Through a fetched parent: the jar takes the jar's entry, the test-jar
	// its own, and a kind nothing manages takes none.
	parent := &RemotePom{Group: "t", Artifact: "bom", Version: "1", Managed: got.Managed}
	files := map[string]string{"pom.xml": hPom("<parent>"+hID("bom")+"<relativePath/></parent>", "<artifactId>app</artifactId>",
		hDeps(hTyped("", "", ""), hTyped("test-jar", "", ""), hTyped("", "tests", ""), hTyped("zip", "", "")))}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	w.SetPomSource(outcomeSource{outcome: RemoteNotFound, has: map[string]*RemotePom{"t:bom:1": parent}})
	var versions []string
	for _, d := range w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		versions = append(versions, d.Version)
	}
	if got := strings.Join(versions, ","); got != "3.0,1.0,2.0," {
		t.Errorf("the jar, the test-jar, the classified jar and a zip of g:m below the fetched BOM: versions %q, want 3.0,1.0,2.0 and none", got)
	}
}

// The modules of a build are the pom's own and those of its profiles that
// are ON; a module's pom may be a file of another name. A profile that is
// off or not determined adds no module, and a module entry that leads out
// of the clone, to a link or to no file names no pom.
func TestTheModulesOfABuild(t *testing.T) {
	bomIn := func(activation string) string {
		files := map[string]string{
			"pom.xml": hRoot("root", hModules("app"), hManaged(r4import("t", "bom", "1")),
				hProfiles(hProfile("p", activation, hModules("bom")))),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
			"bom/pom.xml": hBom(hManaged(r4dep("g", "b", "7.0"))),
		}
		return r6Versions(t, files, "app/pom.xml", &r8Counting{})["g:b"].Version
	}
	for name, c := range map[string]struct{ activation, want string }{
		"a default profile":                   {hByDefault, "7.0"},
		"a profile a property not set starts": {hByPropertyUnset, "7.0"},
		"a profile nothing activates":         {hByPropertySet, ""},
		"a profile the JDK activates":         {hByMachine, ""},
	} {
		if got := bomIn(c.activation); got != c.want {
			t.Errorf("the BOM is a module of %s: g:b at %q, want %q", name, got, c.want)
		}
	}

	outer := t.TempDir()
	root := filepath.Join(outer, "clone")
	for rel, body := range map[string]string{
		"clone/pom.xml": hRoot("root", hModules("named/build-pom.xml", "../outside/other-pom.xml", "linked/link-pom.xml", "absent/no-pom.xml", "named"),
			hManaged(r4import("t", "bom", "1"), r4import("t", "outside", "1"))),
		"clone/named/build-pom.xml": hBom(hManaged(r4dep("g", "b", "7.0"))),
		"clone/linked/real.txt":     "x",
		// OUTSIDE the clone, and a BOM that would answer.
		"outside/other-pom.xml": hRoot("outside", hManaged(r4dep("g", "out", "6.6.6"))),
	} {
		p := filepath.Join(outer, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(outer, "outside", "other-pom.xml"), filepath.Join(root, "linked", "link-pom.xml")); err != nil {
		t.Fatal(err)
	}
	tree := newPomTree(root, nil)
	tree.indexTree()
	var listed []string
	for _, p := range tree.pomFiles {
		rel, _ := filepath.Rel(root, p)
		listed = append(listed, filepath.ToSlash(rel))
	}
	if got := strings.Join(listed, " "); got != "pom.xml named/build-pom.xml" {
		t.Errorf("the poms of the clone: %q; want the root's and the module's own file, each once, and nothing outside the clone", got)
	}
	if len(tree.byCoord["t:outside:1"]) != 0 {
		t.Error("a pom outside the clone was indexed by its coordinates")
	}
	if got := tree.byCoord["t:bom:1"]; len(got) != 1 {
		t.Errorf("the module's pom of another name is indexed %d times under its coordinates, want once", len(got))
	}
}

// A tree in which a profile's activation is the building machine's is not
// read whole: versions were withheld in it, so which managed entry each
// dependency uses is not known, and its entries stay inventoried. The same
// tree with the profile decided is whole, and its unused entry is a note.
func TestATreeWithAnUndecidedProfileIsNotReadWhole(t *testing.T) {
	verdict := func(activation string) MavenManaged {
		files := map[string]string{
			"pom.xml": hRoot("root", hModules("app"), hProps("lib.version", "1.2.3"),
				hManaged(r4dep("g", "m", "${lib.version}"), r4dep("g", "unused", "5.0")),
				hProfiles(hProfile("p", activation, hNineSet))),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
		}
		root := writeTree(t, files)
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
	undecided := verdict(hByMachine)
	if len(undecided.NotWhole) != 1 || undecided.NotWhole[0].Root != "pom.xml" || !strings.Contains(undecided.NotWhole[0].Reason, "machine that builds") {
		t.Errorf("a tree whose root has a profile the JDK activates: not whole %+v; want the one tree, for the profile", undecided.NotWhole)
	}
	if len(undecided.Unused) != 0 {
		t.Errorf("its managed entries were noted as unused and left the inventory: %+v", undecided.Unused)
	}
	for _, activation := range []string{hByDefault, hByPropertyUnset, hByPropertySet} {
		if decided := verdict(activation); len(decided.NotWhole) != 0 || len(decided.Unused) != 1 || decided.Unused[0].Name != "g:unused" {
			t.Errorf("the same tree with a profile that is decided (%s): not whole %+v, unused %+v; want it whole and g:unused noted", activation, decided.NotWhole, decided.Unused)
		}
	}
}
