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

// r16Version is the one row of g:m a tree gives the pom at rel.
func r16Version(t *testing.T, files map[string]string, rel string) string {
	t.Helper()
	return r15Rows(t, files, rel, nil)
}

// r16Profiled is a root pom whose g:m is ${lib.version}, 1, and 9 when a
// profile activated by act is on.
func r16Profiled(act string) string {
	return hRoot("root", hProps("lib.version", "1"), hDeps(r4dep("g", "m", "${lib.version}")),
		hProfiles(hProfile("p", act, hProps("lib.version", "9"))))
}

// Review 16, H1: an UNPREFIXED ${field} is the user property, then the
// model's property (a parent's and a profile's included), then the system
// property, and the field only after them; packaging alone is the field's
// before a property, and -D still stands over it; ${project.*} is the
// field first (probes H1 of batch 14, H1b of batch 15; cases a01, a03,
// a26, a28, x01, x02, x06, x14, z04 to z08).
func TestAnUnprefixedFieldIsAPropertyFirst(t *testing.T) {
	fields := "<name>FIELD</name><description>FIELD</description><inceptionYear>FIELD</inceptionYear>"
	for _, c := range []struct {
		name, props, config, jvm, want string
	}{
		{"name", "", "", "", "1-FIELD"},
		{"name", "PROP", "", "", "1-PROP"},
		{"name", "PROP", "CLI", "", "1-CLI"},
		{"name", "", "", "SYS", "1-SYS"},
		{"name", "PROP", "", "SYS", "1-PROP"},
		{"description", "PROP", "", "", "1-PROP"},
		{"inceptionYear", "PROP", "", "", "1-PROP"},
		{"modelVersion", "PROP", "", "SYS", "1-PROP"},
		{"modelVersion", "", "", "SYS", "1-SYS"},
		{"version", "PROP", "", "", "1-PROP"},
		{"version", "", "", "SYS", "1-SYS"},
		{"groupId", "PROP", "", "", "1-PROP"},
		{"artifactId", "", "", "SYS", "1-SYS"},
		{"packaging", "PROP", "", "SYS", "1-pom"},
		{"packaging", "PROP", "CLI", "", "1-CLI"},
		{"project.name", "PROP", "", "SYS", "1-FIELD"},
		{"pom.description", "PROP", "", "", "1-FIELD"},
	} {
		props := ""
		if c.props != "" {
			props = hProps(c.name, c.props)
		}
		files := map[string]string{"pom.xml": hRoot("root", fields, props, hDeps(r4dep("g", "m", "1-${"+c.name+"}")))}
		if c.config != "" {
			files[".mvn/maven.config"] = "-D" + c.name + "=" + c.config + "\n"
		}
		if c.jvm != "" {
			files[".mvn/jvm.config"] = "-D" + c.name + "=" + c.jvm + "\n"
		}
		if got, want := r16Version(t, files, "pom.xml"), "g:m="+c.want+"|"; got != want {
			t.Errorf("${%s} (property %q, -D %q, system %q): %s; want %s", c.name, c.props, c.config, c.jvm, got, want)
		}
	}
	// A parent's property and a default profile's stand over the child's
	// own field.
	for ref, want := range map[string]string{"name": "1-PPROP", "description": "1-PPROP", "parent.version": "1-PPROP", "version": "1-PPROP"} {
		files := map[string]string{
			"pom.xml":     hRoot("root", hModules("app"), hProps(ref, "PPROP")),
			"app/pom.xml": hChild("root", "", "app", "<name>FIELD</name><description>FIELD</description>", hDeps(r4dep("g", "m", "1-${"+ref+"}"))),
		}
		if got := r16Version(t, files, "app/pom.xml"); got != "g:m="+want+"|" {
			t.Errorf("${%s} with the parent's property: %s; want %s", ref, got, want)
		}
	}
	files := map[string]string{"pom.xml": hRoot("root", fields, hDeps(r4dep("g", "m", "1-${name}")),
		hProfiles(hProfile("d", "<activeByDefault>true</activeByDefault>", hProps("name", "PROF"))))}
	if got := r16Version(t, files, "pom.xml"); got != "g:m=1-PROF|" {
		t.Errorf("${name} with a default profile's property: %s; want 1-PROF", got)
	}
}

// Review 16, M1: organization, scm, issueManagement, ciManagement and the
// list of licenses are inherited WHOLE: the nearest pom that writes the
// element decides, and a field it leaves out is not taken from a parent
// (Maven then refuses the build: withheld). An scm without a tag has the
// tag HEAD; an empty list of licenses is not written (probes M1 of batch
// 15; cases x07, x08, y01 to y05, a20, x15).
func TestAnElementInheritedWholeDecidesItsFields(t *testing.T) {
	notRead := "|" + model.VersionReasonValueNotRead
	for _, c := range []struct {
		name, parent, child, ref, want string
	}{
		{"child organization without a name", "<organization><name>P</name></organization>", "<organization><url>http://x</url></organization>", "project.organization.name", notRead},
		{"child empty organization", "<organization><name>P</name></organization>", "<organization/>", "project.organization.name", notRead},
		{"child without organization", "<organization><name>P</name></organization>", "", "project.organization.name", "1-P|"},
		{"child scm without a tag", "<scm><tag>P</tag></scm>", "<scm><url>http://x</url></scm>", "project.scm.tag", "1-HEAD|"},
		{"parent scm without a tag", "<scm><url>http://x</url></scm>", "", "project.scm.tag", "1-HEAD|"},
		{"child empty tag", "<scm><tag>P</tag></scm>", "<scm><tag></tag></scm>", "project.scm.tag", "1-|"},
		{"no scm anywhere", "", "", "project.scm.tag", notRead},
		{"child issueManagement without a system", "<issueManagement><system>P</system></issueManagement>", "<issueManagement><url>u</url></issueManagement>", "project.issueManagement.system", notRead},
		{"child ciManagement without a system", "<ciManagement><system>P</system></ciManagement>", "<ciManagement><url>u</url></ciManagement>", "project.ciManagement.system", notRead},
		{"child license without a name", "<licenses><license><name>P</name></license></licenses>", "<licenses><license><url>u</url></license></licenses>", "project.licenses[0].name", notRead},
		{"child empty licenses", "<licenses><license><name>P</name></license></licenses>", "<licenses/>", "project.licenses[0].name", "1-P|"},
		{"the second license", "<licenses><license><name>A</name></license><license><name>B</name></license></licenses>", "", "project.licenses[1].name", "1-B|"},
		{"a license past the list", "<licenses><license><name>A</name></license></licenses>", "", "project.licenses[1].name", notRead},
	} {
		files := map[string]string{
			"pom.xml":     hRoot("root", hModules("app"), c.parent),
			"app/pom.xml": hChild("root", "", "app", c.child, hDeps(r4dep("g", "m", "1-${"+c.ref+"}"))),
		}
		want := "g:m=" + c.want
		if strings.HasPrefix(c.want, "|") {
			want = "g:m=" + c.want
		}
		if got := r16Version(t, files, "app/pom.xml"); got != want {
			t.Errorf("%s: %s; want %s", c.name, got, want)
		}
	}
	// A grandparent's name is not taken past a parent that writes the
	// organization without one (y05).
	files := map[string]string{
		"pom.xml":         hRoot("root", hModules("mid"), "<organization><name>G</name></organization>"),
		"mid/pom.xml":     hChild("root", "", "mid", "<packaging>pom</packaging>", hModules("app"), "<organization><url>u</url></organization>"),
		"mid/app/pom.xml": hChild("mid", "", "app", hDeps(r4dep("g", "m", "${project.organization.name}"))),
	}
	if got := r16Version(t, files, "mid/app/pom.xml"); got != "g:m="+notRead {
		t.Errorf("a grandparent's organization name past the parent's organization: %s; want withheld", got)
	}
}

// Review 16, M2: profiles that manage entries lay them over the pom's own
// list; the pom is never copied for them, however many ways its profiles
// come out (a parent of 6,500 entries read in 2,400 module directories with
// different marker files cost 1.6 GB).
func TestProfilesThatManageEntriesAreLaidOverThePom(t *testing.T) {
	var managed, profiles strings.Builder
	for i := 0; i < 200; i++ {
		managed.WriteString(r4dep("g", fmt.Sprintf("a%d", i), "1"))
	}
	const flags = 4
	for i := 0; i < flags; i++ {
		// One entry of its own (z), and one in the place of the pom's (a).
		fmt.Fprintf(&profiles, "<profile><id>p%d</id><activation><file><exists>k%d</exists></file></activation>%s</profile>", i, i,
			hManaged(r4dep("g", fmt.Sprintf("z%d", i), "2"), r4dep("g", fmt.Sprintf("a%d", i), "3")))
	}
	mods := ""
	for j := 0; j < 1<<flags; j++ {
		mods += fmt.Sprintf("<module>d%d</module>", j)
	}
	files := map[string]string{"pom.xml": hRoot("root", "<modules>"+mods+"</modules>", hManaged(managed.String()), "<profiles>"+profiles.String()+"</profiles>")}
	for j := 0; j < 1<<flags; j++ {
		var ds []string
		for i := 0; i < flags; i++ {
			ds = append(ds, r4dep("g", fmt.Sprintf("a%d", i), ""), r4dep("g", fmt.Sprintf("z%d", i), ""))
			if j&(1<<i) != 0 {
				files[fmt.Sprintf("d%d/k%d", j, i)] = ""
			}
		}
		ds = append(ds, r4dep("g", "a150", ""))
		files[fmt.Sprintf("d%d/pom.xml", j)] = hChild("root", "", fmt.Sprintf("m%d", j), hDeps(ds...))
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	for j := 0; j < 1<<flags; j++ {
		var want []string
		for i := 0; i < flags; i++ {
			if j&(1<<i) != 0 {
				want = append(want, fmt.Sprintf("g:a%d=3", i), fmt.Sprintf("g:z%d=2", i))
			} else {
				want = append(want, fmt.Sprintf("g:a%d=1", i), fmt.Sprintf("g:z%d=", i))
			}
		}
		want = append(want, "g:a150=1")
		var got []string
		for _, d := range w.Read(filepath.Join(root, fmt.Sprintf("d%d", j), "pom.xml"), Options{}).Deps {
			got = append(got, d.Name+"="+d.Version)
		}
		if strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("module %d:\n got %v\nwant %v", j, got, want)
		}
	}
	parent := w.pom.model(filepath.Join(root, "pom.xml"))
	if len(parent.injected) < 1<<flags {
		t.Fatalf("the parent is held %d ways; the premise is one per outcome of its %d profiles", len(parent.injected), flags)
	}
	for key, in := range parent.injected {
		if in.m != parent {
			t.Errorf("the parent was copied for the outcome %q of profiles that manage entries", key)
		}
	}
}

// Review 16, M2: the overlay answers as the copy did: an entry in the place
// of the pom's keeps that place, one of its own comes after the pom's, and
// the pom's index is shared and never written.
func TestTheManagedOverlayAnswersAsTheList(t *testing.T) {
	base := &pomModel{managed: []pomManaged{
		{group: "g", artifact: "a", version: "1"},
		{group: "g", artifact: "${x}", version: "1"},
		{group: "g", artifact: "t", version: "1", typ: "zip"},
		{group: "g", artifact: "bom", version: "1", isImport: true, typ: "pom"},
	}}
	b := base.index()
	plain, imports := len(b.plain), b.pomImports
	v := &pomManagedView{base: base}
	if j, ok := v.place((pomManaged{group: "g", artifact: "a"}).mergeKey()); !ok || j != 0 {
		t.Fatalf("the pom's entry g:a is at %d, %v", j, ok)
	}
	v.set(0, pomManaged{group: "g", artifact: "a", version: "2"})
	z := v.push(pomManaged{group: "g", artifact: "z", version: "3"})
	d := v.push(pomManaged{group: "${y}", artifact: "d", version: "4"})
	idx := v.index()
	if z != 4 || d != 5 || v.entry(0).version != "2" || v.entry(1).version != "1" || v.entry(4).version != "3" {
		t.Errorf("places: z %d, d %d, entries %+v %+v %+v", z, d, v.entry(0), v.entry(1), v.entry(4))
	}
	if j, ok := idx.plainAt("g:a"); !ok || j != 0 {
		t.Errorf("g:a is at %d, %v; want its place, 0", j, ok)
	}
	if j, ok := idx.plainAt("g:z"); !ok || j != 4 {
		t.Errorf("g:z is at %d, %v; want 4", j, ok)
	}
	if len(idx.dynamic) != 2 || len(idx.dynByArtifact["d"]) != 1 || len(b.dynamic) != 1 || len(b.dynByArtifact["d"]) != 0 {
		t.Errorf("the reference-keyed entries: view %v %v, pom %v %v", idx.dynamic, idx.dynByArtifact, b.dynamic, b.dynByArtifact)
	}
	if len(b.plain) != plain || idx.pomImports != imports {
		t.Errorf("the pom's index was written, or its imports not shared")
	}
	// A profile's import is filed anew, in order, without the pom's being
	// touched.
	v.push(pomManaged{group: "g", artifact: "bom2", version: "1", isImport: true, typ: "pom"})
	idx = v.index()
	if idx.pomImports == imports || idx.pomImports.base != imports || idx.count() != 2 || len(b.imports) != 1 || idx.pos(0) != 3 || idx.pos(1) != 6 {
		t.Errorf("imports: view %d, pom %v", idx.count(), b.imports)
	}
	if got := len((&mvnInjected{raw: base, mv: v}).managedList()); got != 7 {
		t.Errorf("the list written out has %d entries; want 7", got)
	}
}

// Review 16, M3: an options file of the clone that jvm.config names is read
// as the JVM reads it; one elsewhere is not modelled (the JVM's properties
// are not known, the build's own are); one the JVM refuses leaves the build
// not read (cases v11, v12, v18). A flags file (-XX:Flags) holds flags, and
// one that holds a -D is refused (whole-chunk review 6, RV6-M2: X04).
func TestAnOptionsFileOfTheCloneIsReadAsTheJVMReadsIt(t *testing.T) {
	notRead, notDetermined := "g:m=|"+model.VersionReasonValueNotRead, "g:m=|"+model.VersionReasonProfileNotDetermined
	for _, c := range []struct {
		name, jvm, opts, act, want string
	}{
		{"by the build directory", "-XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/vm.opts\n", "-Dx=1\n", hProperty("x", ""), "g:m=9|"},
		{"relative", "-XX:VMOptionsFile=.mvn/vm.opts\n", "-Dx=1\n", hProperty("x", ""), "g:m=9|"},
		{"not setting the name", "-XX:VMOptionsFile=.mvn/vm.opts\n", "-Dy=1\n", hProperty("x", ""), "g:m=1|"},
		{"quoted", "-XX:VMOptionsFile=.mvn/vm.opts\n", "-Dx='a b' -Dz=\"c\"\n", hProperty("x", "a b"), "g:m=9|"},
		{"a backslash is a character", "-XX:VMOptionsFile=.mvn/vm.opts\n", "-Dx=a\\b\n", hProperty("x", "a\\b"), "g:m=9|"},
		{"missing", "-XX:VMOptionsFile=.mvn/none.opts\n", "", hProperty("x", ""), notRead},
		{"unmatched quote", "-XX:VMOptionsFile=.mvn/vm.opts\n", "-Dx='1\n", hProperty("x", ""), notRead},
		{"naming another", "-XX:VMOptionsFile=.mvn/vm.opts\n", "-XX:VMOptionsFile=.mvn/vm.opts\n", hProperty("x", ""), notRead},
		{"not an option", "-XX:VMOptionsFile=.mvn/vm.opts\n", "x\n", hProperty("x", ""), notRead},
		{"two", "-XX:VMOptionsFile=.mvn/vm.opts -XX:VMOptionsFile=.mvn/vm.opts\n", "-Dx=1\n", hProperty("x", ""), notRead},
		{"outside the clone", "-XX:VMOptionsFile=/etc/vm.opts\n", "", hProperty("x", ""), notDetermined},
		{"flags", "-XX:Flags=.mvn/vm.opts\n", "-Dx=1\n", hProperty("x", ""), notRead},
		// What a pom's own property decides is not the JVM's (v18).
		{"outside, no profile asks", "-XX:VMOptionsFile=/etc/vm.opts\n", "", hProperty("never", "x") + "<file><exists>none</exists></file>", "g:m=1|"},
	} {
		files := map[string]string{"pom.xml": r16Profiled(c.act), ".mvn/jvm.config": c.jvm}
		if c.opts != "" {
			files[".mvn/vm.opts"] = c.opts
		}
		if got := r16Version(t, files, "pom.xml"); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
}

// Review 16, M4: a module two builds list, each started at its own root with
// its own .mvn: a root is read for it only when their contexts are alike;
// otherwise what they disagree on is withheld, and what they agree on is
// read (cases x03, x04).
func TestABuildPerRootWithholdsWhatTheRootsDisagreeOn(t *testing.T) {
	module := hPom(hID("m"), hDeps(r4dep("g", "v", "${v}"), r4dep("g", "w", "${w}")))
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"nested aggregator with its own .mvn", map[string]string{
			".mvn/maven.config": "-Dv=1\n-Dw=5\n", "pom.xml": hRoot("root", hModules("m")),
			"sub/.mvn/maven.config": "-Dv=2\n-Dw=5\n", "sub/pom.xml": hRoot("rs", hModules("../m")), "m/pom.xml": module,
		}, "g:v=|value_not_read g:w=5|"},
		{"sibling aggregators", map[string]string{
			"a/.mvn/maven.config": "-Dv=1\n-Dw=5\n", "a/pom.xml": hRoot("ra", hModules("../m")),
			"b/.mvn/maven.config": "-Dw=5\n", "b/pom.xml": hRoot("rb", hModules("../m")), "m/pom.xml": module,
		}, "g:v=|value_not_read g:w=5|"},
		{"alike", map[string]string{
			".mvn/maven.config": "-Dv=1\n-Dw=5\n", "a/pom.xml": hRoot("ra", hModules("../m")),
			"b/pom.xml": hRoot("rb", hModules("../m")), "m/pom.xml": module,
		}, "g:v=1| g:w=5|"},
		{"profiles asked differently", map[string]string{
			"a/.mvn/maven.config": "-Pq\n-Dw=5\n", "a/pom.xml": hRoot("ra", hModules("../m")),
			"b/.mvn/maven.config": "-Dw=5\n", "b/pom.xml": hRoot("rb", hModules("../m")), "m/pom.xml": module,
		}, "g:v=|value_not_read g:w=5|"},
		// Review 19, M-3: a profile id the builds ask differently is not
		// known; one no pom defines changes nothing (above, r06), one the
		// module has withholds what it sets (c06).
		{"a profile of the module asked differently", map[string]string{
			"a/.mvn/maven.config": "-Pq\n-Dw=5\n", "a/pom.xml": hRoot("ra", hModules("../m")),
			"b/.mvn/maven.config": "-Dw=5\n", "b/pom.xml": hRoot("rb", hModules("../m")),
			"m/pom.xml": hPom(hID("m"), hProps("u", "1"), hDeps(r4dep("g", "u", "${u}"), r4dep("g", "w", "${w}")), hProfiles(hProfile("q", "", hProps("u", "2")))),
		}, "g:u=|profile_not_determined g:w=5|"},
	} {
		if got := r16Version(t, c.files, "m/pom.xml"); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
		// The roots themselves are read from their own directories.
	}
	files := map[string]string{
		".mvn/maven.config": "-Dv=1\n", "pom.xml": hRoot("root", hModules("m"), hDeps(r4dep("g", "r", "${v}"))),
		"sub/.mvn/maven.config": "-Dv=2\n", "sub/pom.xml": hRoot("rs", hModules("../m"), hDeps(r4dep("g", "r", "${v}"))), "m/pom.xml": module,
	}
	if got := r16Version(t, files, "pom.xml") + " " + r16Version(t, files, "sub/pom.xml"); got != "g:r=1| g:r=2|" {
		t.Errorf("each root by its own build: %s", got)
	}
}

// Review 16, M3, M5, L4, L5, L2: what the mvn script makes of a jvm.config.
func TestJVMConfigWordsAsTheScriptMakesThem(t *testing.T) {
	notRead, notDetermined := "g:m=|"+model.VersionReasonValueNotRead, "g:m=|"+model.VersionReasonProfileNotDetermined
	set, unset := hProperty("x", ""), hProperty("!x", "")
	for _, c := range []struct {
		name, jvm, act, want string
	}{
		// M5: a pattern that cannot make a -D changes no property (v20).
		{"-Xlog pattern", "-Xlog:gc*:file=gc.log\n", set, "g:m=1|"},
		{"-Xlog pattern, then -Dx", "-Xlog:gc*:file=gc.log -Dx=1\n", set, "g:m=9|"},
		{"a pattern after a dash alone", "-* -Dy=1\n", set, notRead},
		{"a pattern after two dashes", "--* -Dy=1\n", set, notRead},
		{"a pattern in a -D name", "-Dx*=1\n", set, notDetermined},
		{"a pattern after -D alone", "-D*=1\n", set, notDetermined},
		// Review 19, L-1: the JVM parses --add-opens's value (g06).
		{"a pattern in --add-opens", "--add-opens=*\n", set, notRead},
		{"a pattern in a -D value", "-Dx=a*\n", set, "g:m=9|"},
		{"a pattern in a -D value, asked unset", "-Dx=a*\n", unset, "g:m=1|"},
		{"a pattern that is the whole value", "-Dx=*\n", hProperty("x", "y"), notDetermined},
		{"a pattern in the value of -cp", "-cp lib/* -Dx=1\n", set, notRead},
		// L4: the build's directory is never empty (v13).
		{"the build directory", "-Dx=${MAVEN_PROJECTBASEDIR}\n", set, "g:m=9|"},
		{"the build directory, asked unset", "-Dx=$MAVEN_PROJECTBASEDIR/a\n", unset, "g:m=1|"},
		{"the build directory, asked a value", "-Dx=${MAVEN_PROJECTBASEDIR}\n", hProperty("x", "y"), notDetermined},
		// L5: a backslash is read by one shell's echo and not another's (\c
		// ends all output in dash and macOS's sh).
		// Review 19, L-2: from the first backslash on, the JVM's
		// properties are not known; the words before it are read.
		{"a backslash c", "-Dy=1\\c -Dx=1\n", set, notRead},
		{"a backslash n", "-Dy=a\\n-Dx=1\n", set, notRead},
		{"a backslash after -jar", "-jar x.jar -Dy=a\\b\n", set, notRead},
		// Review 20, M-B: \b changes a character of the word, and leaves it
		// one word: what follows it is read.
		{"a backslash in the value of -cp", "-cp a\\b -Dx=1\n", set, notRead},
		// L2: properties that move the build (v19).
		{"user.dir", "-Duser.dir=/tmp -Dx=1\n", set, notRead},
		{"maven.conf", "-Dmaven.conf=/tmp\n", set, notRead},
		{"maven.home is set again by the script", "-Dmaven.home=/tmp -Dx=1\n", set, "g:m=9|"},
	} {
		files := map[string]string{"pom.xml": r16Profiled(c.act), ".mvn/jvm.config": c.jvm}
		if got := r16Version(t, files, "pom.xml"); got != c.want {
			t.Errorf("%s (%q): %s; want %s", c.name, c.jvm, got, c.want)
		}
	}
	// What the build's own properties decide stands beside a backslash
	// (g07 of review 19: a Windows path, and -Dv in maven.config).
	files := map[string]string{"pom.xml": hRoot("root", hProps("lib.version", "1"), hDeps(r4dep("g", "m", "${v}"), r4dep("g", "l", "${lib.version}"))),
		".mvn/jvm.config": "-Dwin=C:\\Users\\x\n", ".mvn/maven.config": "-Dv=7.1\n"}
	// Review 23, H1: from a backslash on, the command line is the
	// machine's shell's: what rests on it is withheld, -Dv included.
	if got := r16Version(t, files, "pom.xml"); got != "g:m=|"+model.VersionReasonValueNotRead+" g:l=|"+model.VersionReasonValueNotRead {
		t.Errorf("a backslash in jvm.config, -Dv in maven.config: %s; want both withheld", got)
	}
}

// Review 16, M6: Maven trims a value as Java's String.trim does: the
// characters at or below U+0020, and no other space (cases e26 to e29).
func TestAValueIsTrimmedAsJavaTrimsIt(t *testing.T) {
	for _, c := range []struct{ version, props, want string }{
		{"1.0&nbsp;", "", "1.0\u00a0"},
		{"&emsp;2.0", "", "\u20032.0"},
		{"3.0&#160;", "", "3.0\u00a0"},
		{"${v}", "4.0&thinsp;", "4.0\u2009"},
		{" \t5.0&#32;\n", "", "5.0"},
		{"${v}", " 6.0 ", "6.0"},
	} {
		props := ""
		if c.props != "" {
			props = hProps("v", c.props)
		}
		files := map[string]string{"pom.xml": hRoot("root", props, hDeps(r4dep("g", "m", c.version)))}
		if got := r16Version(t, files, "pom.xml"); got != "g:m="+c.want+"|" {
			t.Errorf("<version>%s</version> (v %q): %q; want %q", c.version, c.props, got, c.want)
		}
	}
	if got := mvnTrim("\x01\x1f a\u00a0\u2009 \x20"); got != "a\u00a0\u2009" {
		t.Errorf("mvnTrim: %q", got)
	}
}

// Review 16, L2: a build whose maven.config, extensions.xml or jvm.config
// Maven refuses gives no row a version, and one it starts with is read
// (probes L2 of batch 16; cases m23, m26, e34, e35, v19).
func TestABuildMavenRefusesIsWithheld(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	pom := hRoot("root", hProps("lib.version", "1"), hDeps(r4dep("g", "m", "${lib.version}")))
	for _, c := range []struct {
		name, file, text, want string
	}{
		{"-llr", "maven.config", "-llr\n", notRead},
		{"--legacy-local-repository", "maven.config", "--legacy-local-repository\n", notRead},
		{"--builder smart", "maven.config", "--builder\nsmart\n", notRead},
		{"-b SingleThreaded", "maven.config", "-b\nSingleThreaded\n", notRead},
		{"--builder=multithreaded", "maven.config", "--builder=multithreaded\n", "g:m=1|"},
		{"-b singlethreaded", "maven.config", "-b\nsinglethreaded\n", "g:m=1|"},
		{"--color foo", "maven.config", "--color\nfoo\n", notRead},
		{"--color never", "maven.config", "--color\nnever\n", "g:m=1|"},
		{"-T 0", "maven.config", "-T\n0\n", notRead},
		{"-T -1", "maven.config", "-T\n-1\n", notRead},
		{"-T 1C on one line", "maven.config", "-T 1C\n", "g:m=1|"},
		{"-T 2.5C", "maven.config", "-T\n2.5C\n", "g:m=1|"},
		{"-T4", "maven.config", "-T4\n", "g:m=1|"},
		{"-t missing", "maven.config", "-t\nmissing.xml\n", notRead},
		{"-gt missing", "maven.config", "-gt\nmissing.xml\n", notRead},
		{"-t present", "maven.config", "-t\npom.xml\n", "g:m=1|"},
		{"extensions with text", "extensions.xml", "<extensions>&nbsp;</extensions>\n", notRead},
		{"extensions with an undefined entity", "extensions.xml", "<extensions>&bogus;</extensions>\n", notRead},
		{"extensions with another element", "extensions.xml", "<extensions><foo/></extensions>\n", notRead},
		{"extensions with another root", "extensions.xml", "<foo/>\n", notRead},
		{"extensions empty", "extensions.xml", "", notRead},
		{"an extension without a version", "extensions.xml", "<extensions><extension><groupId>a</groupId><artifactId>b</artifactId></extension></extensions>\n", notRead},
		{"an extension written twice over", "extensions.xml", "<extensions><extension><groupId>a</groupId><groupId>a</groupId><artifactId>b</artifactId><version>1</version></extension></extensions>\n", notRead},
		{"extensions with a space by reference", "extensions.xml", "<extensions>&#32;</extensions>\n", "g:m=1|"},
		{"extensions with none", "extensions.xml", "<extensions xmlns=\"http://maven.apache.org/EXTENSIONS/1.0.0\"/>\n", "g:m=1|"},
		{"extensions with one", "extensions.xml", "<?xml version=\"1.0\"?>\n<!-- c -->\n<extensions>\n  <extension><groupId>a</groupId><artifactId>b</artifactId><version>1</version><classLoadingStrategy>self-first</classLoadingStrategy></extension>\n</extensions>\n", "g:m=1|"},
	} {
		files := map[string]string{"pom.xml": pom, ".mvn/" + c.file: c.text}
		if got := r16Version(t, files, "pom.xml"); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
}

// Review 16, L3: a row withheld because what manages it, or what it is
// written with, is a value nothing gives has a reason (cases a20, r05).
func TestAWithheldRowAlwaysHasAReason(t *testing.T) {
	for _, files := range []map[string]string{
		{
			"pom.xml":     hRoot("root", hModules("app"), "<url>5.5</url>", hManaged(r4dep("g", "m", "${project.url}"))),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
		},
		{
			"pom.xml":     hRoot("root", hModules("app"), "<licenses><license><name>20.0</name></license></licenses>"),
			"app/pom.xml": hChild("root", "", "app", "<licenses><license><url>u</url></license></licenses>", hDeps(r4dep("g", "m", "${project.licenses[0].name}"))),
		},
		{
			"pom.xml":     hRoot("root", hModules("app"), hManaged(r4dep("g", "m", "${nothing.sets.it}"))),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
		},
	} {
		if got := r16Version(t, files, "app/pom.xml"); got != "g:m=|"+model.VersionReasonValueNotRead {
			t.Errorf("%s; want withheld with value_not_read", got)
		}
	}
}

// Review 16, M3: the JVM's options-file reader, as probed.
func TestTheOptionsFileWordsAreTheJVMs(t *testing.T) {
	for text, want := range map[string]string{
		"-Dx='a b' -Dy=\"c d\" -Dz=e#f\n-Dq='u\"v'": "-Dx=a b|-Dy=c d|-Dz=e#f|-Dq=u\"v",
		"  -Da\t-Db\r\n\v-Dc\f":                     "-Da|-Db|-Dc",
		"-Dx=a\\tb":                                 "-Dx=a\\tb",
		"'-D'x":                                     "-Dx",
		"":                                          "",
	} {
		words, ok := mvnVMOptionsWords(text)
		if got := strings.Join(words, "|"); !ok || got != want {
			t.Errorf("%q: %q, %v; want %q", text, got, ok, want)
		}
	}
	if _, ok := mvnVMOptionsWords("-Dx='1"); ok {
		t.Error("an unmatched quote was read")
	}
}
