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

// The whole-chunk review, round 2, of the Maven reader. Each case's want is
// Maven 3.10.0's answer, run offline (help:effective-pom) in every start
// directory the case names.

// wr2RootTree is the reviewer's R tree: a module m whose profile is on when
// ${project.rootDirectory}/marker exists, listed by the aggregator of each
// start directory named, with the extra files given.
func wr2RootTree(starts []string, extra ...string) map[string]string {
	files := map[string]string{
		"m/pom.xml": `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>m</artifactId><version>1</version>` +
			`<properties><lib.version>1.2.3</lib.version></properties>` +
			`<dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>${lib.version}</version></dependency></dependencies>` +
			`<profiles><profile><id>f</id><activation><file><exists>${project.rootDirectory}/marker</exists></file></activation>` +
			`<properties><lib.version>9.9.9</lib.version></properties></profile></profiles></project>`,
	}
	for _, s := range starts {
		files[s+"/pom.xml"] = `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>` + s +
			`</artifactId><version>1</version><packaging>pom</packaging><modules><module>../m</module></modules></project>`
	}
	for i := 0; i+1 < len(extra); i += 2 {
		files[extra[i]] = extra[i+1]
	}
	return files
}

// M2-1: ${project.rootDirectory} of a pom with no .mvn above it is the
// directory of the build's .mvn, else the build's start; two builds that
// list one pom and differ only in that were one context, and the pom was
// read as the first build reads it (R5, R6, R8). Where the builds' answers
// differ the profile is not determined and the row withheld; where they agree (R7) it is theirs. Maven
// 3.10.0, started in each aggregator: R1 9.9.9; R2 9.9.9; R3 1.2.3; R4
// 1.2.3; R5 9.9.9 from r1, 1.2.3 from r2; R6 1.2.3 from r1, 9.9.9 from r2;
// R7 9.9.9 from both; R8 9.9.9 from r1, 1.2.3 from r2.
func TestTwoBuildsWithDifferentRootDirectoriesAreTwoContexts(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonProfileNotDetermined
	one, two := []string{"r1"}, []string{"r1", "r2"}
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"R1: the start's .mvn, the marker beside it", wr2RootTree(one, "r1/.mvn/keep", "", "r1/marker", "x"), "g:m=9.9.9|"},
		{"R2: no .mvn, the marker in the start", wr2RootTree(one, "r1/marker", "x"), "g:m=9.9.9|"},
		{"R3: no .mvn, the marker above the start", wr2RootTree(one, "marker", "x"), "g:m=1.2.3|"},
		{"R4: the start's .mvn, the marker above it", wr2RootTree(one, "r1/.mvn/keep", "", "marker", "x"), "g:m=1.2.3|"},
		{"R5: two starts, the marker in the first", wr2RootTree(two, "r1/marker", "x"), notRead},
		{"R6: two starts, the marker in the second", wr2RootTree(two, "r2/marker", "x"), notRead},
		{"R7: two starts, a marker in each", wr2RootTree(two, "r1/marker", "x", "r2/marker", "x"), "g:m=9.9.9|"},
		{"R8: two starts with alike .mvn, the marker in the first", wr2RootTree(two, "r1/.mvn/maven.config", "-B\n", "r2/.mvn/maven.config", "-B\n", "r1/marker", "x"), notRead},
	} {
		if got := r19Read(t, c.files, "m/pom.xml")["m/pom.xml"]; got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// M2-1, the merge itself: a merge of builds whose fallback roots differ has
// none (mvnRootDirectory not known); one of builds that agree has theirs;
// and a pom with a .mvn above it is that .mvn's directory whatever the
// merge says.
func TestAMergeOfBuildsWithDifferentFallbackRootsHasNone(t *testing.T) {
	root := writeTree(t, map[string]string{"r1/pom.xml": "x", "r2/pom.xml": "x", "m/pom.xml": "x", "c/.mvn/keep": "", "c/d/pom.xml": "x"})
	at := func(rel string) string { return filepath.Join(root, filepath.FromSlash(rel)) }
	s := &mvnBuilds{root: root}
	r1, r2 := s.at(at("r1")), s.at(at("r2"))
	if r1.sig == r2.sig {
		t.Fatal("two builds started in different directories with no .mvn have one signature")
	}
	m := s.merged([]*mvnBuild{r1, r2}, at("m/pom.xml"))
	if m.unread != "" {
		t.Errorf("the merge is not read (%q): the fallback root is no reason to withhold the whole command line", m.unread)
	}
	if dir, known := mvnRootDirectory(m, root, at("m")); known {
		t.Errorf("the merge of r1 and r2 gives the root directory %q; want it not known", dir)
	}
	if dir, known := mvnRootDirectory(m, root, at("c/d")); !known || dir != at("c") {
		t.Errorf("a pom under c/.mvn, in the merge: %q %t; want %q", dir, known, at("c"))
	}
	for _, part := range []*mvnBuild{r1, r2} {
		if dir, known := mvnRootDirectory(part, root, at("m")); !known || dir != part.start {
			t.Errorf("the part started in %s gives %q %t; want its start", part.start, dir, known)
		}
	}
	// Two builds under one .mvn, started apart (not shared: a file named
	// against the start), have one fallback root: their merge keeps it.
	c1 := &mvnBuild{root: root, start: at("c"), configDir: at("c")}
	c2 := &mvnBuild{root: root, start: at("c/d"), configDir: at("c"), on: map[string]bool{"p": true}}
	for _, b := range []*mvnBuild{c1, c2} {
		b.sig = b.signature()
		b.id = len(s.ids) + 1
		s.ids[b.sig] = b.id
	}
	if dir, known := mvnRootDirectory(s.merged([]*mvnBuild{c1, c2}, at("m/pom.xml")), root, at("m")); !known || dir != at("c") {
		t.Errorf("a merge of two builds of one .mvn: %q %t; want %q", dir, known, at("c"))
	}
}

// wr2JTree is a pom with one dependency at ${v}, and the build's
// maven.config and jvm.config ("" for none).
func wr2JTree(mavenConfig, jvmConfig string) map[string]string {
	files := map[string]string{
		".mvn/maven.config": mavenConfig,
		"pom.xml":           hPom(hID("app"), hDeps(r4dep("g", "m", "${v}"))),
	}
	if jvmConfig != "" {
		files[".mvn/jvm.config"] = jvmConfig
	}
	return files
}

// M2-2: Maven resolves a jvm.config -D that a maven.config -D refers to,
// the maven.config -D options first again, and refuses to start on a cycle
// through them ("Detected the following recursive expression cycle"):
// every value that rests on the command line is then withheld, -Dv=2.0
// too. A cycle among JVM properties no maven.config -D reaches is none,
// and a maven.config -D that sets a name stands over the JVM's. Maven
// 3.10.0: j1v, j4v, j7v and j10v refused; j5v, j8v and j9v 2.0.
func TestACycleThroughJvmConfigIsABuildMavenDoesNotStart(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	for _, c := range []struct {
		name, mavenConfig, jvmConfig, want string
	}{
		{"j1v: a -> b (jvm) -> a", "-Da=${b}\n-Dv=2.0\n", "-Db=${a}\n", notRead},
		{"j4v: a -> b (jvm) -> c (jvm) -> b", "-Da=${b}\n-Dv=2.0\n", "-Db=${c} -Dc=${b}\n", notRead},
		{"j7v: a -> b (jvm) -> b", "-Da=${b}\n-Dv=2.0\n", "-Db=${b}\n", notRead},
		{"j10v: b (jvm) refers to a, which maven.config sets", "-Da=${b}\n-Dv=2.0\n", "-Db=${a}x -Da=7\n", notRead},
		{"j5v: a cycle of the JVM's that no -D reaches", "-Da=1.0\n-Dv=2.0\n", "-Db=${c} -Dc=${b}\n", "g:m=2.0|"},
		{"j8v: a chain through the JVM's to a value", "-Da=${b}\n-Dv=2.0\n", "-Db=${c} -Dc=1.5\n", "g:m=2.0|"},
		{"j9v: maven.config sets b, over the JVM's", "-Da=${b}\n-Db=1\n-Dv=2.0\n", "-Db=${a}\n", "g:m=2.0|"},
	} {
		if got := r19Read(t, wr2JTree(c.mavenConfig, c.jvmConfig), "pom.xml")["pom.xml"]; got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
	// The cycle, names in the order they refer, the same every time.
	for i := 0; i < 20; i++ {
		args, verdict := mvnConfigArguments("-Dz=1\n-Da=${b}\n")
		if verdict != mvnConfigRead {
			t.Fatal(verdict)
		}
		b := &mvnBuild{user: args.user, system: map[string]string{"b": "${c}", "c": "${b}"}}
		if got := strings.Join(b.resolveUserValues(nil), " "); got != "b c b" {
			t.Fatalf("run %d: cycle %q; want b c b", i, got)
		}
		// A JVM property whose value is not known is no step.
		b = &mvnBuild{user: map[string]string{"a": "${b}"}, system: map[string]string{"b": "${a}"}, systemUnread: true}
		if got := b.resolveUserValues(nil); got != nil {
			t.Fatalf("a JVM whose properties are not read: cycle %q; want none", got)
		}
	}
}

// M2-I6: the note of a cycle lists its first mvnCycleNamesListed names and
// how many more there are (a cycle of 50,000 names was a note of 550 KB).
func TestTheCycleNoteIsBounded(t *testing.T) {
	short := []string{"a", "b", "a"}
	if got := mvnCycleText(short); got != "a -> b -> a" {
		t.Errorf("a short cycle: %q", got)
	}
	var sb strings.Builder
	const n = 50000
	for i := 0; i < n; i++ {
		fmt.Fprintf(&sb, "-Da%06d=${a%06d}\n", i, (i+1)%n)
	}
	root := writeTree(t, map[string]string{".mvn/maven.config": sb.String(), "pom.xml": hPom(hID("app"))})
	var notes []string
	s := &mvnBuilds{root: root, warn: func(msg, _ string, _ error) { notes = append(notes, msg) }}
	if b := s.at(root); b.unread == "" {
		t.Fatal("a cycle of 50,000 names was read")
	}
	if len(notes) != 1 {
		t.Fatalf("notes %d; want one", len(notes))
	}
	more := fmt.Sprintf(" -> and %d more)", n+1-mvnCycleNamesListed)
	if !strings.HasSuffix(notes[0], more) || len(notes[0]) > len(errUserValueCycle.Error())+mvnCycleNamesListed*len(" -> a000000")+len(more)+len(" (") {
		t.Errorf("the note is %d bytes, ending %q; want the first %d names and %q", len(notes[0]), notes[0][max(0, len(notes[0])-80):], mvnCycleNamesListed, more)
	}
}

// M2-3: a > inside a quoted attribute value does not end the tag, in each
// reader of a dependency's children: a tree's, a pom alone, and a pom alone
// that does not decode (the fallback scanner). Maven 3.10.0 gives m 1.0 and
// n 2.0 (tree q1).
func TestAGreaterThanInsideAnAttributeValueIsTheValues(t *testing.T) {
	deps := `<dependency><groupId>g</groupId><artifactId>m</artifactId><version note="a>b">1.0</version></dependency>` +
		`<dependency><groupId n='x>"y'>g</groupId><artifactId>n</artifactId><version>2.0</version></dependency>`
	pom := hPom(hID("app"), hDeps(deps))
	want := "g:m=1.0 g:n=2.0"
	rows := func(list []model.LibyearDep) string {
		var out []string
		for _, d := range list {
			if !d.ManagedEntry {
				out = append(out, d.Name+"="+d.Version)
			}
		}
		sort.Strings(out)
		return strings.Join(out, " ")
	}
	root := writeTree(t, map[string]string{"pom.xml": pom})
	if got := rows(NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps); got != want {
		t.Errorf("in a tree: %q; want %q", got, want)
	}
	if got := rows(ParsePomXMLVersions(pom)); got != want {
		t.Errorf("alone: %q; want %q", got, want)
	}
	if got := rows(ParsePomXMLVersions(pom + "<unclosed>")); got != want {
		t.Errorf("alone, not decoding: %q; want %q", got, want)
	}
	for _, c := range []struct {
		block string
		want  map[string]string
	}{
		{`<dependency><version note="a>b">1.0</version></dependency>`, map[string]string{"version": "1.0"}},
		{`<dependency><version note='a>b' x="'>">1.0</version></dependency>`, map[string]string{"version": "1.0"}},
		{`<dependency><groupId a="x/">g</groupId></dependency>`, map[string]string{"groupId": "g"}},
		{`<dependency><groupId>g</groupId><version note="a>b`, map[string]string{"groupId": "g"}},
		// A value that is not closed is no tag's end (Maven refuses the pom).
		{`<dependency><groupId>g</groupId><version note="a>b</version></dependency>`, map[string]string{"groupId": "g"}},
	} {
		if got := pomChildTexts(c.block); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%q: %q; want %q", c.block, got, c.want)
		}
	}
}

// M2-4: which stored extracts are of an earlier shape (DUE for asking
// again): none with no Raw; and one of an earlier Shape only when an entry,
// of the pom or of a profile, may be an import whose scope was not kept.
func TestWhichExtractsAreOfAnEarlierShape(t *testing.T) {
	entry := func(typ string, imp bool, scope string) []RemoteManaged {
		return []RemoteManaged{{Group: "t", Artifact: "bom", Version: "1", Type: typ, Import: imp, Scope: scope}}
	}
	for _, c := range []struct {
		name string
		pom  RemotePom
		want bool
	}{
		{"no Raw", RemotePom{}, true},
		{"no Raw, of the shape of now", RemotePom{Shape: RemotePomShape}, true},
		{"Raw, earlier, nothing managed", RemotePom{Raw: &RemotePomRaw{}}, false},
		{"Raw, earlier, a referenced type", RemotePom{Raw: &RemotePomRaw{Managed: entry("${bt}", false, "")}}, true},
		{"Raw, earlier, type pom, no Scope", RemotePom{Raw: &RemotePomRaw{Managed: entry("pom", false, "")}}, true},
		{"Raw, earlier, a literal import", RemotePom{Raw: &RemotePomRaw{Managed: entry("pom", true, "")}}, false},
		{"Raw, earlier, a jar", RemotePom{Raw: &RemotePomRaw{Managed: entry("", false, "")}}, false},
		{"Raw, earlier, a Scope kept", RemotePom{Raw: &RemotePomRaw{Managed: entry("${bt}", false, "import")}}, false},
		{"Raw, earlier, in a profile", RemotePom{Raw: &RemotePomRaw{Profiles: []RemotePomProfile{{ID: "p", Managed: entry("${bt}", false, "")}}}}, true},
		{"Raw, of the shape of now", RemotePom{Shape: RemotePomShape, Raw: &RemotePomRaw{Managed: entry("pom", false, "")}}, false},
	} {
		if got := c.pom.EarlierShape(); got != c.want {
			t.Errorf("%s: %t; want %t", c.name, got, c.want)
		}
	}
	if pom, err := ParseRemotePom(`<project><groupId>g</groupId><artifactId>a</artifactId><version>1</version></project>`); err != nil || pom.Shape != RemotePomShape || pom.EarlierShape() {
		t.Errorf("a pom parsed now: %+v, %v; want the shape of now", pom, err)
	}
}
