// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The whole-chunk review, round 4, of the Maven reader. Each case's want is
// Maven 3.10.0's answer, run offline (help:effective-pom) on the JDK the
// harness runs (27.0.1.0.3), or the reader's withholding where that answer
// is the building machine's; the case names are the review's (K, P, Q) and
// fixM4's (T).

// wr4Tree is a root pom whose g:m is version (${v} when empty), with the
// property v 1, a .mvn/maven.config and a .mvn/jvm.config (each written
// when not empty), and the files of extra.
func wr4Tree(mavenConfig, jvmConfig, version string, extra map[string]string) map[string]string {
	if version == "" {
		version = "${v}"
	}
	files := map[string]string{"pom.xml": hPom(hID("r"), hProps("v", "1"), hDeps(r4dep("g", "m", version)))}
	if mavenConfig != "" {
		files[".mvn/maven.config"] = mavenConfig
	}
	if jvmConfig != "" {
		files[".mvn/jvm.config"] = jvmConfig
	}
	for rel, text := range extra {
		files[rel] = text
	}
	return files
}

type wr4Case struct {
	name, mavenConfig, jvmConfig, version string
	extra                                 map[string]string
	want                                  string
}

func wr4Check(t *testing.T, cases []wr4Case) {
	t.Helper()
	for _, c := range cases {
		if got := r19Read(t, wr4Tree(c.mavenConfig, c.jvmConfig, c.version, c.extra), "pom.xml")["pom.xml"]; got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

const wr4NotRead = "g:m=|" + model.VersionReasonValueNotRead

// M4-2: the mvn script of Maven 3.10.0 puts its own -Dclassworlds.conf,
// -Dmaven.home, -Dlibrary.jline.path,
// -Dorg.jline.terminal.exec.redirectPipeCreationMode and
// -Dmaven.multiModuleProjectDirectory after jvm.config's options
// (libexec/bin/mvn, the exec), and the JVM takes the last -D of a name; the
// java launcher sets java.class.path (from the script's -classpath) and
// sun.java.command after them, and the class library java.version. What
// jvm.config writes for one of them is no step of a cycle: Maven 3.10.0
// builds each of these with 2.0, where the reader refused a cycle.
func TestWhatTheMachineSetsAfterJvmConfigIsNoStepOfACycle(t *testing.T) {
	two := "g:m=2.0|"
	wr4Check(t, []wr4Case{
		{name: "K30k: maven.home", mavenConfig: "-Da=${maven.home}\n-Dv=2.0\n", jvmConfig: "-Dmaven.home=${a}\n", want: two},
		{name: "K30p: maven.home, a pattern", mavenConfig: "-Da=${maven.home}\n-Dv=2.0\n", jvmConfig: "-Dmaven.home=${a}*\n", want: two},
		{name: "K31p: maven.multiModuleProjectDirectory", mavenConfig: "-Da=${maven.multiModuleProjectDirectory}\n-Dv=2.0\n", jvmConfig: "-Dmaven.multiModuleProjectDirectory=x*${a}\n", want: two},
		{name: "K32p: classworlds.conf", mavenConfig: "-Da=${classworlds.conf}\n-Dv=2.0\n", jvmConfig: "-Dclassworlds.conf=${a}*\n", want: two},
		{name: "K35p: library.jline.path", mavenConfig: "-Da=${library.jline.path}\n-Dv=2.0\n", jvmConfig: "-Dlibrary.jline.path=${a}*\n", want: two},
		{name: "P01k: java.version", mavenConfig: "-Da=${java.version}\n-Dv=2.0\n", jvmConfig: "-Djava.version=${a}\n", want: two},
		{name: "P01p: java.version, a pattern", mavenConfig: "-Da=${java.version}\n-Dv=2.0\n", jvmConfig: "-Djava.version=${a}*\n", want: two},
		{name: "P06k: java.class.path", mavenConfig: "-Da=${java.class.path}\n-Dv=2.0\n", jvmConfig: "-Djava.class.path=${a}\n", want: two},
		{name: "P06p: java.class.path, a pattern", mavenConfig: "-Da=${java.class.path}\n-Dv=2.0\n", jvmConfig: "-Djava.class.path=${a}*\n", want: two},
		{name: "P07k: sun.java.command", mavenConfig: "-Da=${sun.java.command}\n-Dv=2.0\n", jvmConfig: "-Dsun.java.command=${a}\n", want: two},
		{name: "P07p: sun.java.command, a pattern", mavenConfig: "-Da=${sun.java.command}\n-Dv=2.0\n", jvmConfig: "-Dsun.java.command=${a}*\n", want: two},
		{name: "T09k: twice, known and a pattern", mavenConfig: "-Da=${maven.home}\n-Dv=2.0\n", jvmConfig: "-Dmaven.home=${a} -Dmaven.home=${a}*\n", want: two},
		{name: "T11k: in the options file jvm.config names", mavenConfig: "-Da=${java.version}\n-Dv=2.0\n",
			jvmConfig: "-XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o\n", extra: map[string]string{".mvn/o": "-Djava.version=${a}\n"}, want: two},
		{name: "T12k: reached through a JVM property", mavenConfig: "-Da=${b}\n-Dv=2.0\n", jvmConfig: "-Db=${java.version} -Djava.version=${a}\n", want: two},
	})
}

// M4-3: nor is it the value: the value is the building machine's, and a
// version that rests on it is withheld. Maven 3.10.0 gives 27.0.1.0.3 for
// Q1 (jvm.config's 1.0 the reader stored), native,reflection for K34k and
// T07v, and refuses the others (a path is no version).
func TestWhatTheMachineSetsAfterJvmConfigIsNotJvmConfigsValue(t *testing.T) {
	wr4Check(t, []wr4Case{
		{name: "Q1: java.version", jvmConfig: "-Djava.version=1.0\n", version: "${java.version}", want: wr4NotRead},
		{name: "K33k: maven.home", jvmConfig: "-Dmaven.home=1.0\n", version: "${maven.home}", want: wr4NotRead},
		{name: "K34k: the jline pipe mode", jvmConfig: "-Dorg.jline.terminal.exec.redirectPipeCreationMode=1.0\n", version: "${org.jline.terminal.exec.redirectPipeCreationMode}", want: wr4NotRead},
		{name: "T04v: java.class.path", jvmConfig: "-Djava.class.path=1.0\n", version: "${java.class.path}", want: wr4NotRead},
		{name: "T05v: sun.java.command", jvmConfig: "-Dsun.java.command=1.0\n", version: "${sun.java.command}", want: wr4NotRead},
		{name: "T06v: classworlds.conf", jvmConfig: "-Dclassworlds.conf=1.0\n", version: "${classworlds.conf}", want: wr4NotRead},
		{name: "T07v: the jline pipe mode, no jvm.config", version: "${org.jline.terminal.exec.redirectPipeCreationMode}", want: wr4NotRead},
		{name: "T08v: maven.multiModuleProjectDirectory", jvmConfig: "-Dmaven.multiModuleProjectDirectory=1.0\n", version: "${maven.multiModuleProjectDirectory}", want: wr4NotRead},
		{name: "T10k: through a -D of maven.config", mavenConfig: "-Dv=${maven.home}\n", jvmConfig: "-Dmaven.home=1.0\n", want: wr4NotRead},
	})
}

// M4-3, the names the JDK the harness runs (27) also sets again after the
// command line (each set to ZZZ by a -D before -classpath, as the mvn
// script places jvm.config's options, and read back from
// System.getProperties): the virtual machine's own (java.vm.*,
// java.vm.specification.*, jdk.debug), the class library's (java.runtime.*,
// java.specification.*, java.vendor*, java.version.date,
// java.class.version, native.encoding, sun.jnu.encoding), the launcher's
// sun.java.launcher, and sun.boot.library.path, which it keeps behind the
// JDK's own directory. That they are set again on EVERY virtual machine
// Maven runs on is not shown, so jvm.config's value is the machine's (set,
// not known) and still a step of a cycle: a version that rests on one is
// withheld, never jvm.config's. Maven 3.10.0 on JDK 27: 27.0.1.0.3 (Q2,
// T02v), Homebrew (T01v), 2.0 (P08k, P08p, T01k, T02k: withheld), and a
// cycle (T03k).
func TestWhatTheJDKMaySetAgainIsWithheldNotGiven(t *testing.T) {
	wr4Check(t, []wr4Case{
		{name: "Q2: java.vm.version", jvmConfig: "-Djava.vm.version=1.0\n", version: "${java.vm.version}", want: wr4NotRead},
		{name: "T01v: java.vendor", jvmConfig: "-Djava.vendor=1.0\n", version: "${java.vendor}", want: wr4NotRead},
		{name: "T02v: java.runtime.version", jvmConfig: "-Djava.runtime.version=1.0\n", version: "${java.runtime.version}", want: wr4NotRead},
		{name: "P08k: java.vm.version", mavenConfig: "-Da=${java.vm.version}\n-Dv=2.0\n", jvmConfig: "-Djava.vm.version=${a}\n", want: wr4NotRead},
		{name: "P08p: java.vm.version, a pattern", mavenConfig: "-Da=${java.vm.version}\n-Dv=2.0\n", jvmConfig: "-Djava.vm.version=${a}*\n", want: wr4NotRead},
		{name: "T01k: java.vendor", mavenConfig: "-Da=${java.vendor}\n-Dv=2.0\n", jvmConfig: "-Djava.vendor=${a}\n", want: wr4NotRead},
		{name: "T02k: java.runtime.version", mavenConfig: "-Da=${java.runtime.version}\n-Dv=2.0\n", jvmConfig: "-Djava.runtime.version=${a}\n", want: wr4NotRead},
		{name: "T03k: sun.boot.library.path", mavenConfig: "-Da=${sun.boot.library.path}\n-Dv=2.0\n", jvmConfig: "-Dsun.boot.library.path=${a}\n", want: wr4NotRead},
	})
}

// M4-2, the controls: a property the JVM keeps as jvm.config writes it is a
// step of a cycle, and Maven 3.10.0 refuses each of these ("Detected the
// following recursive expression cycle"). Unchanged by the round; pinned.
func TestWhatTheJVMKeepsFromJvmConfigIsAStepOfACycle(t *testing.T) {
	var cases []wr4Case
	for _, c := range []struct{ id, name string }{
		{"P02", "os.name"}, {"P03", "user.name"}, {"P05", "line.separator"}, {"P09", "path.separator"},
		{"P10", "java.io.tmpdir"}, {"P11", "java.library.path"}, {"P12", "maven.version"},
		{"P13", "maven.build.version"}, {"P14", "env.X"},
	} {
		mc := "-Da=${" + c.name + "}\n-Dv=2.0\n"
		cases = append(cases,
			wr4Case{name: c.id + "k: " + c.name, mavenConfig: mc, jvmConfig: "-D" + c.name + "=${a}\n", want: wr4NotRead},
			wr4Case{name: c.id + "p: " + c.name + ", a pattern", mavenConfig: mc, jvmConfig: "-D" + c.name + "=${a}*\n", want: wr4NotRead})
	}
	wr4Check(t, cases)
}

// M4-2 and M4-3 at mvnJVMConfig: a -D of a name the machine sets after
// jvm.config sets nothing, in the file's words, a pattern and an options
// file alike; one the JDK may set again is set, its value not known and
// kept as written (a step of a cycle); every other name is as before.
func TestJvmConfigLeavesWhatTheMachineSetsAgainToTheMachine(t *testing.T) {
	system, unsure, setUnknown, written, _, verdict := mvnJVMConfig(
		"-Dmaven.home=1 -Djava.version=${a}* -Dsun.java.command=*x -Dlibrary.jline.path= -Djava.vendor=1.0 -Djava.vm.version=${a}* -Djava.vm.info= -Dx=1 -XX:VMOptionsFile=o\n",
		func(string) (string, mvnTri) { return "-Djava.class.path=2 -Djava.vm.name=3 -Dy=2", mvnOn })
	if verdict != mvnConfigRead {
		t.Fatalf("verdict %d", verdict)
	}
	if want := map[string]string{"x": "1", "y": "2"}; !reflect.DeepEqual(system, want) {
		t.Errorf("system %q; want %q", system, want)
	}
	// One the JDK may set again, written empty: empty, or the machine's.
	if want := map[string]bool{"java.vm.info": true}; !reflect.DeepEqual(unsure, want) {
		t.Errorf("unsure %v; want %v", unsure, want)
	}
	if want := map[string]bool{"java.vendor": true, "java.vm.version": true, "java.vm.name": true}; !reflect.DeepEqual(setUnknown, want) {
		t.Errorf("setUnknown %v; want %v", setUnknown, want)
	}
	if want := map[string]string{"java.vendor": "1.0", "java.vm.version": "${a}*", "java.vm.name": "3", "java.vm.info": ""}; !reflect.DeepEqual(written, want) {
		t.Errorf("written %q; want %q", written, want)
	}
	// Every name of the two lists is a name the machine sets: none is one
	// only a command line sets (systemProperty answers it set, or not known).
	for _, list := range []map[string]bool{mvnSetAfterJVMConfig, mvnJDKMaySetAgain} {
		for name := range list {
			if mvnSetAfterJVMConfig[name] && mvnJDKMaySetAgain[name] {
				t.Errorf("%s is in both lists", name)
			}
			if p := (&mvnBuild{}).systemProperty(name); p.set == mvnOff || p.known {
				t.Errorf("%s, with no jvm.config: %+v; want set or not known, and its value the machine's", name, p)
			}
		}
	}
}

// M4-1: the context bound counts the contexts a pom is reached in again,
// as 0.29.310 did (whole-chunk review 4 reverted round 3's M3-1, which
// counted readings and held every context's rows of the pom at once: 16,384
// tops with no .mvn, each its own context by its start alone, put a pom of
// 1,000 dependencies at 6.4 GB). A pom more such tops list than
// mvnRootContexts is past the bound: its command line is withheld (Maven
// 3.10.0 gives 1.0 there, MANY1025: a known over-withholding), and it is
// read in no context of a part.
func TestAPomPastTheContextBoundIsReadInNoMoreContextsThanTheBound(t *testing.T) {
	m := hPom(hID("m"), hProps("v", "1.0"), hDeps(r4dep("g", "d", "${v}")))
	root := writeTree(t, wr3ManyTops(mvnRootContexts+1, m))
	w := NewWalk(root, nil)
	path := filepath.Join(root, "m", "pom.xml")
	var rows []string
	for _, d := range w.Read(path, Options{}).Deps {
		rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
	}
	if got := strings.Join(rows, " "); got != "g:d=|"+model.VersionReasonValueNotRead {
		t.Errorf("a pom %d tops list: %q; want withheld", mvnRootContexts+1, got)
	}
	if !w.pom.rootsPast[path] {
		t.Errorf("a pom %d tops list is not past the bound", mvnRootContexts+1)
	}
	if parts := len(w.pom.buildOfPom(w.pom.model(path)).parts); parts > mvnRootContexts {
		t.Errorf("a pom %d tops list is read in %d parts; want at most %d", mvnRootContexts+1, parts, mvnRootContexts)
	}
}

// M4-1, the cost: the reviewer's heavy shape (zz_rv4_heavy_test.go): k
// tops with no .mvn each list the aggregator a, which lists m; m's parent
// manages d dependencies at ${pv}, m declares them, and a profile of m
// activated by ${project.rootDirectory}/marker sets pv (a marker in every
// top, or in none). Its size is k tops and d dependencies; at four times
// both, a reader that reads m once per top allocates sixteen times as much
// (snapF), one that withholds past the bound four times. Judged as the
// scaling harness judges a shape (scalingCost, scalingLimit).
func TestReadingAPomPastTheContextBoundIsNotTheTopsTimesItsRows(t *testing.T) {
	heavy := func(scale int, marker bool) map[string]string {
		k, d := scale*(mvnRootContexts+1), scale*32
		var mgmt, deps strings.Builder
		for i := 0; i < d; i++ {
			fmt.Fprintf(&mgmt, "<dependency><groupId>g</groupId><artifactId>d%d</artifactId><version>${pv}</version></dependency>", i)
			fmt.Fprintf(&deps, "<dependency><groupId>g</groupId><artifactId>d%d</artifactId></dependency>", i)
		}
		files := map[string]string{
			"p/pom.xml": `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>p</artifactId><version>1</version><packaging>pom</packaging>` +
				`<properties><pv>1.0</pv></properties><dependencyManagement><dependencies>` + mgmt.String() + `</dependencies></dependencyManagement></project>`,
			"m/pom.xml": `<project><modelVersion>4.0.0</modelVersion><parent><groupId>t</groupId><artifactId>p</artifactId><version>1</version><relativePath>../p/pom.xml</relativePath></parent>` +
				`<artifactId>m</artifactId><dependencies>` + deps.String() + `</dependencies>` +
				`<profiles><profile><id>f</id><activation><file><exists>${project.rootDirectory}/marker</exists></file></activation>` +
				`<properties><pv>9.9.9</pv></properties></profile></profiles></project>`,
			"a/pom.xml": hRoot("a", hModules("../m")),
		}
		for i := 0; i < k; i++ {
			files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("t%d", i), hModules("../a"))
			if marker {
				files[fmt.Sprintf("t%d/marker", i)] = "x"
			}
		}
		return files
	}
	for _, marker := range []bool{false, true} {
		s := scalingShape{name: fmt.Sprintf("tops with no .mvn over a pom of many dependencies (a marker in each: %t)", marker),
			files: func(n int) map[string]string { return heavy(n, marker) },
			reads: func(int) []string { return []string{"m/pom.xml"} }}
		small, _, _ := scalingCost(t, s, 1)
		large, _, _ := scalingCost(t, s, 4)
		if small == 0 {
			t.Fatalf("%s: nothing allocated", s.name)
		}
		ratio := float64(large) / float64(small)
		t.Logf("%s: %.1fx the allocation (%d -> %d bytes)", s.name, ratio, small, large)
		if ratio > scalingLimit {
			t.Errorf("%s: %.1fx the allocation at four times the tops and the dependencies (%d -> %d bytes); want at most %.0fx",
				s.name, ratio, small, large, scalingLimit)
		}
	}
}

// M4-3, every name of the two lists by name (the harness's list on JDK 27,
// written out here so that a name dropped from the reader's lists fails): a
// jvm.config -D of one to 1.0 is not the version of ${name}; the version is
// the machine's, and withheld.
func TestNoNameTheMachineSetsAgainTakesJvmConfigsValue(t *testing.T) {
	var cases []wr4Case
	for _, name := range []string{
		// Set again on every machine (mvnSetAfterJVMConfig).
		"classworlds.conf", "maven.home", "library.jline.path", "org.jline.terminal.exec.redirectPipeCreationMode",
		"maven.multiModuleProjectDirectory", "java.class.path", "sun.java.command", "java.version",
		// Set again by JDK 27 (mvnJDKMaySetAgain).
		"java.vm.version", "java.vm.name", "java.vm.vendor", "java.vm.info", "java.vm.compressedOopsMode",
		"java.vm.specification.version", "java.vm.specification.vendor", "java.vm.specification.name", "jdk.debug",
		"java.runtime.version", "java.runtime.name", "java.version.date", "java.class.version",
		"java.specification.version", "java.specification.vendor", "java.specification.name",
		"java.vendor", "java.vendor.version", "java.vendor.url", "java.vendor.url.bug",
		"native.encoding", "sun.jnu.encoding", "sun.management.compiler", "sun.java.launcher", "sun.boot.library.path",
	} {
		cases = append(cases, wr4Case{name: name, jvmConfig: "-D" + name + "=1.0\n", version: "${" + name + "}", want: wr4NotRead})
	}
	wr4Check(t, cases)
}
