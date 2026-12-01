// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Review 20, H-A: a default profile that a root asks off and another root
// does not is neither on nor off: the "on either way" rule holds for a
// profile whose own activator is not known, never for one whose request is
// not (cases p08, p14 to p19: Maven 8.0 from a, 8.1 from b).
func TestADefaultProfileOneRootAsksOffIsNotOn(t *testing.T) {
	module := hPom(hID("m"), hProps("v", "8.0"), hDeps(r4dep("g", "m", "${v}")),
		hProfiles(hProfile("d", "<activeByDefault>true</activeByDefault>", hProps("v", "8.1"))))
	for _, c := range []struct {
		name, ask, want string
	}{
		{"-P !d", "-P\n!d\n", "g:m=|" + model.VersionReasonProfileNotDetermined},
		{"-P -d", "-P\n-d\n", "g:m=|" + model.VersionReasonProfileNotDetermined},
		{"-P x, which no pom defines", "-P\nx\n", "g:m=8.1|"},
		// Review 21, F2: asked on by one root and not by the other, a
		// default profile is on from both (za03, za11).
		{"-P d", "-P\nd\n", "g:m=8.1|"},
	} {
		files := map[string]string{
			"a/.mvn/maven.config": c.ask, "a/pom.xml": hRoot("ra", hModules("../m")),
			"b/pom.xml": hRoot("rb", hModules("../m")), "m/pom.xml": module,
		}
		// The root that asks sorts first, and second.
		for _, order := range [][2]string{{"a", "b"}, {"b", "a"}} {
			f := map[string]string{}
			for k, v := range files {
				switch {
				case k[0] == 'a':
					k = order[0] + k[1:]
				case k[0] == 'b':
					k = order[1] + k[1:]
				}
				f[k] = v
			}
			if got := r16Version(t, f, "m/pom.xml"); got != c.want {
				t.Errorf("%s, asked by root %s: %s; want %s", c.name, order[0], got, c.want)
			}
		}
	}
	// Review 21, F3: each root decides the profile with its own request
	// and the profile's own activator; the roots agree (za04, za05, za06,
	// za14).
	for _, c := range []struct{ name, act, ask, want string }{
		{"a file activator that holds, asked on", hFile("exists", "on"), "-P\nd\n", "g:m=8.1|"},
		{"a file activator that does not hold, asked off", hFile("exists", "off"), "-P\n!d\n", "g:m=8.0|"},
		{"no activator, asked off", "", "-P\n!d\n", "g:m=8.0|"},
		{"an activator that holds everywhere, asked on", hProperty("!nope", ""), "-P\nd\n", "g:m=8.1|"},
		{"an activator that holds everywhere, asked off", hProperty("!nope", ""), "-P\n!d\n", "g:m=|" + model.VersionReasonProfileNotDetermined},
	} {
		f := map[string]string{
			"a/.mvn/maven.config": c.ask, "a/pom.xml": hRoot("ra", hModules("../m")),
			"b/pom.xml": hRoot("rb", hModules("../m")), "m/on": "",
			"m/pom.xml": hPom(hID("m"), hProps("v", "8.0"), hDeps(r4dep("g", "m", "${v}")), hProfiles(hProfile("d", c.act, hProps("v", "8.1")))),
		}
		if got := r16Version(t, f, "m/pom.xml"); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
	// One build: a default profile whose activator is not known is on
	// either way, as before.
	files := map[string]string{"pom.xml": hRoot("root", hProps("v", "8.0"), hDeps(r4dep("g", "m", "${v}")),
		hProfiles(hProfile("d", "<activeByDefault>true</activeByDefault><jdk>[17,)</jdk>", hProps("v", "8.1"))))}
	if got := r16Version(t, files, "pom.xml"); got != "g:m=8.1|" {
		t.Errorf("a default profile whose activator is not known: %s; want 8.1", got)
	}
}

// Review 20, H-B: roots that give a CI-friendly name different values make
// it not known in a BOM their module imports, read in any order (k01, k02,
// k03); a name they agree on is read.
func TestCIFriendlyValuesTheRootsDisagreeOnAreNotKnown(t *testing.T) {
	bom := hRoot("bom", hProps("revision", "0", "sha1", "0"), hManaged(r4dep("g", "r", "${revision}"), r4dep("g", "s", "${sha1}")))
	root := func(a string) string {
		// The roots import the BOM too (k02): read first, they make its
		// model for their own values.
		return hRoot(a, hModules("../m", "../bom"), hManaged(r4import("t", "bom", "1")), hDeps(r4dep("g", "r", "")))
	}
	files := map[string]string{
		"a/.mvn/maven.config": "-Drevision=2.1\n-Dsha1=7\n", "a/pom.xml": root("ra"),
		"b/.mvn/maven.config": "-Drevision=2.2\n-Dsha1=7\n", "b/pom.xml": root("rb"),
		"bom/pom.xml": bom,
		"m/pom.xml":   hPom(hID("m"), hManaged(r4import("t", "bom", "1")), hDeps(r4dep("g", "r", ""), r4dep("g", "s", ""))),
	}
	want := "g:r=|" + model.VersionReasonValueNotRead + " g:s=7|"
	for _, order := range [][]string{{"m/pom.xml"}, {"a/pom.xml", "b/pom.xml", "bom/pom.xml", "m/pom.xml"}, {"bom/pom.xml", "m/pom.xml"}} {
		if got := r19Read(t, files, order...)["m/pom.xml"]; got != want {
			t.Errorf("read in the order %v: %s; want %s", order, got, want)
		}
	}
}

// Review 20, H-C: Maven merges a profile's managed entry by group, artifact,
// type and classifier, not scope: a profile can make an import an entry of
// compile scope, and back (probes H-C of batch 17; cases i16, i19, i22,
// i23).
func TestAProfileCanChangeTheScopeOfAManagedEntry(t *testing.T) {
	boms := map[string]string{
		"ba/pom.xml": hRoot("ba", hManaged(r4dep("g", "m", "1.1"))),
		"bb/pom.xml": hRoot("bb", hManaged(r4dep("g", "m", "1.2"))),
		"pom.xml":    hRoot("root", hModules("ba", "bb", "app")),
	}
	entry := func(scope string) string {
		s := "<dependency><groupId>t</groupId><artifactId>ba</artifactId><version>1</version><type>pom</type>"
		if scope != "" {
			s += "<scope>" + scope + "</scope>"
		}
		return s + "</dependency>"
	}
	for _, c := range []struct {
		name, base, profile, act, want string
	}{
		{"import to compile", "import", "compile", "<activeByDefault>true</activeByDefault>", "g:m=1.2|"},
		{"import to no scope", "import", "", "<activeByDefault>true</activeByDefault>", "g:m=1.2|"},
		{"compile to import", "compile", "import", "<activeByDefault>true</activeByDefault>", "g:m=1.1|"},
		{"import to compile, by a file", "import", "compile", hFile("exists", "on"), "g:m=1.2|"},
		{"import kept, by a file that is not there", "import", "compile", hFile("exists", "off"), "g:m=1.1|"},
		{"import to compile, the profile not known", "import", "compile", "<jdk>[17,)</jdk>", "g:m=|" + model.VersionReasonProfileNotDetermined},
		{"compile to import, the profile not known", "compile", "import", "<jdk>[17,)</jdk>", "g:m=|" + model.VersionReasonProfileNotDetermined},
	} {
		files := map[string]string{"app/on": ""}
		for k, v := range boms {
			files[k] = v
		}
		files["app/pom.xml"] = hChild("root", "", "app", hManaged(entry(c.base), r4import("t", "bb", "1")), hDeps(r4dep("g", "m", "")),
			hProfiles(hProfile("d", c.act, hManaged(entry(c.profile)))))
		if got := r16Version(t, files, "app/pom.xml"); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
}

// Review 20, M-A: a refused context of a module directory is that
// directory's: the root that has the toolchains file reads (t01b, t02, t03,
// t04, t18), whatever is read first.
func TestARefusedToolchainsFileOfAModuleIsNotTheRoots(t *testing.T) {
	for _, config := range []string{"-t\ntc.xml\n-Dv=2.1\n", "--toolchains=tc.xml\n-Dv=2.1\n", "-gt\ntc.xml\n-Dv=2.1\n"} {
		files := map[string]string{
			".mvn/maven.config": config, "tc.xml": "<toolchains/>\n",
			"pom.xml":     hRoot("root", hModules("app"), hDeps(r4dep("g", "m", "${v}"))),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", "${v}"))),
		}
		for _, order := range [][]string{{"app/pom.xml", "pom.xml"}, {"pom.xml", "app/pom.xml"}} {
			got := r19Read(t, files, order...)
			if got["pom.xml"] != "g:m=2.1|" || got["app/pom.xml"] != "g:m=2.1|" {
				t.Errorf("%q read in the order %v: %v; want 2.1 for both", config, order, got)
			}
		}
	}
}

// Review 20, M-B and L-A, review 23, H1 and M2: what follows a word that
// leaves only the JVM's properties unknown is still read for a refusal that
// holds on every machine (j01 to j14); a pattern is taken in the option
// families the JVM takes it in (l01, l04, l07, l09), and refused in the
// others; from a word with a backslash on, the command line is the
// machine's shell's (dash, bash with xpg_echo and bash elsewhere each make
// their own of it), and what rests on it is withheld; a value option whose
// value starts with a dash is refused (e16, e19, e20).
func TestJVMConfigRefusalsAfterAnUnknownWord(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	set := hProperty("x", "")
	for _, c := range []struct {
		jvm, want string
	}{
		{"-D* -version\n", notRead},
		{"-Dq* foo\n", notRead},
		{"-D*=1 -Duser.dir=x\n", notRead},
		{"-Xlog:x -XX:Flags=f -version\n", notRead},
		{"-Db=1 -cp -version -Db=2\n", notRead},
		{"-Db=1 --module-path -Dx=1\n", notRead},
		{"-cp a.jar -Dx=1\n", "g:m=9|"},
		// A backslash: the command line from it on is the shell's.
		{"-Dz=a\\b -version\n", notRead},
		{"-Dz=a\\c -version\n", notRead},
		{"-Dz=a\\nb -Dx=1\n", notRead},
		{"-Duser.dir=C:\\temp\n", notRead},
		{"-Dx=C:\\Users\\y\n", notRead},
		{"-Dz=C:\\Users -Dx=1\n", notRead},
		{"-cp a\\b -Dx=1\n", notRead},
		{"-ea:* -Dx=1\n", "g:m=9|"},
		{"-verbose:gc* -Dx=1\n", "g:m=9|"},
		{"-da:org.x...* -Dx=1\n", "g:m=9|"},
		{"--enable-native-access=ALL-* -Dx=1\n", "g:m=9|"},
		{"-esa* -Dx=1\n", notRead},
		{"--add-modules=ALL-* -Dx=1\n", notRead},
	} {
		files := map[string]string{"pom.xml": r16Profiled(set), ".mvn/jvm.config": c.jvm}
		if got := r16Version(t, files, "pom.xml"); got != c.want {
			t.Errorf("%q: %s; want %s", c.jvm, got, c.want)
		}
	}
}

// Review 20, I-2: ${project.organization.url} is the organization's url,
// inherited with the element whole.
func TestTheOrganizationsURLIsRead(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	for _, c := range []struct{ parent, child, want string }{
		{"<organization><name>n</name><url>6.0</url></organization>", "", "g:m=6.0|"},
		{"<organization><url>6.0</url></organization>", "<organization><name>c</name></organization>", notRead},
		{"", "<organization><url>6.1</url></organization>", "g:m=6.1|"},
		{"", "", notRead},
	} {
		files := map[string]string{
			"pom.xml":     hRoot("root", hModules("app"), c.parent),
			"app/pom.xml": hChild("root", "", "app", c.child, hDeps(r4dep("g", "m", "${project.organization.url}"))),
		}
		if got := r16Version(t, files, "app/pom.xml"); got != c.want {
			t.Errorf("parent %q, child %q: %s; want %s", c.parent, c.child, got, c.want)
		}
	}
}

// Review 21, F1 and F7: an import two poms share is read for each with
// what its build has of the names the import's model reads, the CI-friendly
// names included: m, built by a root with -Drevision=9.1 and one without,
// does not take n's reading of the BOM, nor n m's, in either order (ze01).
func TestASharedImportIsReadForEachBuild(t *testing.T) {
	bom := hRoot("bom", hProps("revision", "9.0"), hManaged(r4dep("g", "m", "${revision}")))
	user := func(a string) string {
		return hPom(hID(a), hManaged(r4import("t", "bom", "1")), hDeps(r4dep("g", "m", "")))
	}
	files := map[string]string{
		"a/.mvn/maven.config": "-Drevision=9.1\n", "a/pom.xml": hRoot("ra", hModules("../m", "../bom")),
		"b/pom.xml":   hRoot("rb", hModules("../m", "../n", "../bom")),
		"bom/pom.xml": bom, "m/pom.xml": user("m"), "n/pom.xml": user("n"),
	}
	want := map[string]string{"m/pom.xml": "g:m=|" + model.VersionReasonValueNotRead, "n/pom.xml": "g:m=9.0|"}
	for _, order := range [][]string{{"m/pom.xml", "n/pom.xml"}, {"n/pom.xml", "m/pom.xml"}} {
		got := r19Read(t, files, order...)
		for rel, w := range want {
			if got[rel] != w {
				t.Errorf("read in the order %v: %s is %s; want %s", order, rel, got[rel], w)
			}
		}
	}
	// A profile activator the import reads, by a name m's build has as not
	// known (the roots give x different values) and n's as not set (zb12).
	bomx := hRoot("bom", hProps("v", "12.0"), hManaged(r4dep("g", "m", "${v}")), hProfiles(hProfile("p", hProperty("x", ""), hProps("v", "12.1"))))
	files["bom/pom.xml"], files["a/.mvn/maven.config"] = bomx, "-Dx=1\n"
	want = map[string]string{"m/pom.xml": "g:m=|" + model.VersionReasonProfileNotDetermined, "n/pom.xml": "g:m=12.0|"}
	for _, order := range [][]string{{"m/pom.xml", "n/pom.xml"}, {"n/pom.xml", "m/pom.xml"}} {
		got := r19Read(t, files, order...)
		for rel, w := range want {
			if got[rel] != w {
				t.Errorf("activator, read in the order %v: %s is %s; want %s", order, rel, got[rel], w)
			}
		}
	}
}

// Review 21, F7: an entry that manages the dependency itself, which a
// profile whose state is not known would make an import, is not its
// version either way, though the version is the same (ze02).
func TestAnEntryAProfileMayMakeAnImportIsNotKnown(t *testing.T) {
	entry := func(scope string) string {
		s := "<dependency><groupId>t</groupId><artifactId>bx</artifactId><version>1</version><type>pom</type>"
		if scope != "" {
			s += "<scope>" + scope + "</scope>"
		}
		return s + "</dependency>"
	}
	files := map[string]string{
		"pom.xml": hRoot("root", hModules("bx"), hManaged(entry("")),
			hDeps("<dependency><groupId>t</groupId><artifactId>bx</artifactId><type>pom</type></dependency>"),
			hProfiles(hProfile("j", "<jdk>[17,)</jdk>", hManaged(entry("import"))))),
		"bx/pom.xml": hRoot("bx", hManaged(r4dep("g", "m", "3.0"))),
	}
	if got := r16Version(t, files, "pom.xml"); got != "t:bx=|"+model.VersionReasonProfileNotDetermined {
		t.Errorf("%s; want withheld: the entry may be an import", got)
	}
}

// Review 21, F5: a nearer pom's entry of the merge key of a parent's import
// takes its place, whatever its scope, before any import is read (probes F5
// of batch 18; zc07, zc09, zc16, zd05).
func TestANearerEntryShadowsAParentsImport(t *testing.T) {
	boms := map[string]string{
		"bx/pom.xml": hRoot("bx", hManaged(r4dep("g", "m", "1.1"))),
		"by/pom.xml": hRoot("by", hManaged(r4dep("g", "m", "1.2"))),
		"pom.xml":    hRoot("root", hModules("bx", "by", "app"), hManaged(r4import("t", "bx", "1"), r4import("t", "by", "1"))),
	}
	plain := func(typ, scope string) string {
		s := "<dependency><groupId>t</groupId><artifactId>bx</artifactId><version>1</version>"
		if typ != "" {
			s += "<type>" + typ + "</type>"
		}
		if scope != "" {
			s += "<scope>" + scope + "</scope>"
		}
		return s + "</dependency>"
	}
	for _, c := range []struct{ name, child, want string }{
		{"a plain pom entry", hManaged(plain("pom", "")), "g:m=1.2|"},
		{"of runtime scope", hManaged(plain("pom", "runtime")), "g:m=1.2|"},
		{"a jar entry: another key", hManaged(plain("", "")), "g:m=1.1|"},
		{"by a default profile", hProfiles(hProfile("d", "<activeByDefault>true</activeByDefault>", hManaged(plain("pom", "")))), "g:m=1.2|"},
		{"by a profile not known", hProfiles(hProfile("d", "<jdk>[17,)</jdk>", hManaged(plain("pom", "")))), "g:m=|" + model.VersionReasonProfileNotDetermined},
		{"the child imports by", hManaged(r4import("t", "by", "1")), "g:m=1.2|"},
	} {
		files := map[string]string{}
		for k, v := range boms {
			files[k] = v
		}
		files["app/pom.xml"] = hChild("root", "", "app", c.child, hDeps(r4dep("g", "m", "")))
		if got := r16Version(t, files, "app/pom.xml"); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
}

// Review 21, F6: an import a profile whose state is not known makes a plain
// entry gives its version when the imports after it give the same (zc18).
func TestAnUncertainImportGivesWhatEveryWayGives(t *testing.T) {
	for _, c := range []struct{ y, want string }{
		{"48.1", "g:m=48.1|"},
		{"48.2", "g:m=|" + model.VersionReasonProfileNotDetermined},
	} {
		files := map[string]string{
			"bx/pom.xml": hRoot("bx", hManaged(r4dep("g", "m", "48.1"))),
			"by/pom.xml": hRoot("by", hManaged(r4dep("g", "m", c.y))),
			"pom.xml": hRoot("root", hModules("bx", "by"), hManaged(r4import("t", "bx", "1"), r4import("t", "by", "1")), hDeps(r4dep("g", "m", "")),
				hProfiles(hProfile("e", hProperty("env.X", ""), hManaged("<dependency><groupId>t</groupId><artifactId>bx</artifactId><version>1</version><type>pom</type></dependency>")))),
		}
		if got := r16Version(t, files, "pom.xml"); got != c.want {
			t.Errorf("y manages %s: %s; want %s", c.y, got, c.want)
		}
	}
}
