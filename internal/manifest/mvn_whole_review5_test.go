// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"bytes"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The whole-chunk review, round 5, of the Maven reader. Each case's want is
// Maven 3.10.0's answer, run offline (help:effective-pom) on the JDK the
// harness runs (27.0.1.0.3), or the reader's withholding where that answer
// is the building machine's; the case names are the review's (R, Jc) and
// fixM5's (A, B, C).

// wr5Pom is rv5's oracle pom: g:m at version (${v} when empty), the property
// v 1, and, when activation is not empty, a profile f under it that sets v
// to 9.9.9.
func wr5Pom(version, activation string) string {
	if version == "" {
		version = "${v}"
	}
	profile := ""
	if activation != "" {
		profile = "<profiles><profile><id>f</id><activation>" + activation + "</activation>" +
			"<properties><v>9.9.9</v></properties></profile></profiles>"
	}
	return "<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>r</artifactId><version>1</version>" +
		"<properties><v>1</v></properties><dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId>" +
		"<version>" + version + "</version></dependency></dependencies>" + profile + "</project>\n"
}

// wr5Prop is a <property> activation of name, with a <value> when value is
// not empty.
func wr5Prop(name, value string) string {
	if value == "" {
		return "<property><name>" + name + "</name></property>"
	}
	return "<property><name>" + name + "</name><value>" + value + "</value></property>"
}

type wr5Case struct {
	name, mavenConfig, jvmConfig, version, activation string
	extra                                             map[string]string
	want                                              string
}

func wr5Check(t *testing.T, cases []wr5Case) {
	t.Helper()
	for _, c := range cases {
		extra := map[string]string{"pom.xml": wr5Pom(c.version, c.activation)}
		for rel, text := range c.extra {
			extra[rel] = text
		}
		if got := r19Read(t, wr4Tree(c.mavenConfig, c.jvmConfig, "", extra), "pom.xml")["pom.xml"]; got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

const (
	wr5One      = "g:m=1|"
	wr5Profile  = "g:m=9.9.9|"
	wr5Two      = "g:m=2.0|"
	wr5NotKnown = "g:m=|" + model.VersionReasonProfileNotDetermined
)

// R5-M1: MavenCli sets maven.version and maven.build.version (to the
// running Maven's) after it has resolved maven.config's -D options and
// before it builds a model, so a -D of either in jvm.config is set (on every
// machine, empty or not: A1, A2, A9), its value is not known to the model
// (R60, R61, R63, R69, A5, A8: Maven 3.10.0 gives its own), and it is still
// a step of a cycle as written (A3, A4, A10, A11: Maven refuses). R64, a
// maven.config -D that refers to it, is withheld where Maven gives
// jvm.config's 1.0 (decided: the brief's R5-M1).
func TestWhatMavenSetsAgainBeforeTheModelIsWithheldNotGiven(t *testing.T) {
	opt := "-XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o\n"
	wr5Check(t, []wr5Case{
		{name: "R60: maven.version", jvmConfig: "-Dmaven.version=1.0\n", version: "${maven.version}", want: wr4NotRead},
		{name: "R61: maven.build.version", jvmConfig: "-Dmaven.build.version=1.0\n", version: "${maven.build.version}", want: wr4NotRead},
		{name: "A5: in the options file", jvmConfig: opt, version: "${maven.version}", extra: map[string]string{".mvn/o": "-Dmaven.version=1.0\n"}, want: wr4NotRead},
		{name: "A8: a pattern", jvmConfig: "-Dmaven.version=x*\n", version: "${maven.version}", want: wr4NotRead},
		{name: "R64: through a -D of maven.config", mavenConfig: "-Dv=${maven.version}\n", jvmConfig: "-Dmaven.version=1.0\n", want: wr4NotRead},
		{name: "R63: activation by maven.version's value", jvmConfig: "-Dmaven.version=1.0\n", activation: wr5Prop("maven.version", "1.0"), want: wr5NotKnown},
		{name: "R69: activation by maven.build.version's value", jvmConfig: "-Dmaven.build.version=1.0\n", activation: wr5Prop("maven.build.version", "1.0"), want: wr5NotKnown},
		{name: "A1: written empty, still set", jvmConfig: "-Dmaven.version=\n", activation: wr5Prop("maven.version", ""), want: wr5Profile},
		{name: "A2: written empty, still set", jvmConfig: "-Dmaven.build.version=\n", activation: wr5Prop("maven.build.version", ""), want: wr5Profile},
		{name: "A9: written empty, !name", jvmConfig: "-Dmaven.build.version=\n", activation: wr5Prop("!maven.build.version", ""), want: wr5One},
		{name: "A3: a cycle through maven.version", mavenConfig: "-Da=${maven.version}\n-Dv=2.0\n", jvmConfig: "-Dmaven.version=${a}\n", want: wr4NotRead},
		{name: "A4: a cycle through maven.build.version", mavenConfig: "-Da=${maven.build.version}\n-Dv=2.0\n", jvmConfig: "-Dmaven.build.version=${a}\n", want: wr4NotRead},
		{name: "A10: a cycle through the options file", mavenConfig: "-Da=${maven.version}\n-Dv=2.0\n", jvmConfig: opt, extra: map[string]string{".mvn/o": "-Dmaven.version=${a}\n"}, want: wr4NotRead},
		{name: "A11: a cycle through a pattern", mavenConfig: "-Da=${maven.version}\n-Dv=2.0\n", jvmConfig: "-Dmaven.version=${a}*\n", want: wr4NotRead},
		// Controls, unchanged: maven.config's -D stands; the name is set.
		{name: "R62: maven.config's -D", mavenConfig: "-Dmaven.version=1.0\n", version: "${maven.version}", want: "g:m=1.0|"},
		{name: "A6: maven.config's over jvm.config's", mavenConfig: "-Dmaven.version=2.0\n", jvmConfig: "-Dmaven.version=1.0\n", version: "${maven.version}", want: wr5Two},
		{name: "R68: !maven.version", jvmConfig: "-Dmaven.version=1.0\n", activation: wr5Prop("!maven.version", ""), want: wr5One},
		{name: "A7: no jvm.config", activation: wr5Prop("maven.version", ""), want: wr5Profile},
		// MavenCli sets maven.build.version on every machine, as
		// maven.version (A12, A13; withheld before 0.29.313).
		{name: "A12: maven.build.version, no jvm.config", activation: wr5Prop("maven.build.version", ""), want: wr5Profile},
		{name: "A13: !maven.build.version, no jvm.config", activation: wr5Prop("!maven.build.version", ""), want: wr5One},
		{name: "A14: ${maven.build.version}, no jvm.config", version: "${maven.build.version}", want: wr4NotRead},
	})
}

// R5-M3: a JVM property with which the JVM or Maven does not start
// (java.home, java.system.class.loader,
// java.nio.file.spi.DefaultFileSystemProvider, jdk.module.main: any value,
// in any form, R01v, R31, R36, R37, B4, B6, B11 to B14) makes the build one
// that is not read; one whose effect depends on the JDK makes every row that
// rests on the command line withheld: java.security.manager in any form
// (JDK 8 and 11, which Maven 3.10.0's Java 8 classes run on, load its value
// as a class, "allow" and "disallow" among them; JDK 12 to 23 take both
// words; JDK 24 and later refuse every value but disallow: R30, B1, B2, B8,
// B20, B22 refused on 27; R35 and B9 built on 27, withheld as decided), and
// java.ext.dirs or java.endorsed.dirs with a value that is not empty
// (JDK 8 takes them, 9 and later refuse them wherever they stand: R32, R33,
// B3, B16, B17).
func TestAJVMPropertyThatStopsTheStartOrDependsOnTheJDKIsNotRead(t *testing.T) {
	opt := "-XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o\n"
	o := func(text string) map[string]string { return map[string]string{".mvn/o": text} }
	wr5Check(t, []wr5Case{
		{name: "R01v: java.home", jvmConfig: "-Djava.home=1.0\n", want: wr4NotRead},
		{name: "B12: java.home, empty", jvmConfig: "-Djava.home=\n", want: wr4NotRead},
		{name: "B4: java.home, a pattern", jvmConfig: "-Djava.home=x*\n", want: wr4NotRead},
		{name: "R31: java.system.class.loader", jvmConfig: "-Djava.system.class.loader=x.Y\n", want: wr4NotRead},
		{name: "B14: java.system.class.loader, empty", jvmConfig: "-Djava.system.class.loader=\n", want: wr4NotRead},
		{name: "B6: java.system.class.loader, in the options file", jvmConfig: opt, extra: o("-Djava.system.class.loader=x.Y\n"), want: wr4NotRead},
		{name: "R36: DefaultFileSystemProvider", jvmConfig: "-Djava.nio.file.spi.DefaultFileSystemProvider=x.Y\n", want: wr4NotRead},
		{name: "B13: DefaultFileSystemProvider, empty", jvmConfig: "-Djava.nio.file.spi.DefaultFileSystemProvider=\n", want: wr4NotRead},
		{name: "R37: jdk.module.main", jvmConfig: "-Djdk.module.main=x\n", want: wr4NotRead},
		{name: "B11: jdk.module.main, empty", jvmConfig: "-Djdk.module.main=\n", want: wr4NotRead},
		{name: "R30: java.security.manager=allow", jvmConfig: "-Djava.security.manager=allow\n", want: wr4NotRead},
		{name: "B1: java.security.manager, no value", jvmConfig: "-Djava.security.manager\n", want: wr4NotRead},
		{name: "B2: java.security.manager=default", jvmConfig: "-Djava.security.manager=default\n", want: wr4NotRead},
		{name: "B20: java.security.manager=Disallow", jvmConfig: "-Djava.security.manager=Disallow\n", want: wr4NotRead},
		{name: "B22: java.security.manager, a pattern", jvmConfig: "-Djava.security.manager=dis*\n", want: wr4NotRead},
		{name: "B8: disallow, then allow", jvmConfig: "-Djava.security.manager=disallow -Djava.security.manager=allow\n", want: wr4NotRead},
		{name: "R35: disallow (JDK 8 and 11 refuse it)", jvmConfig: "-Djava.security.manager=disallow\n", want: wr4NotRead},
		{name: "B9: allow, then disallow (JDK 8 and 11 refuse it)", jvmConfig: "-Djava.security.manager=allow -Djava.security.manager=disallow\n", want: wr4NotRead},
		{name: "R32: java.endorsed.dirs", jvmConfig: "-Djava.endorsed.dirs=x\n", want: wr4NotRead},
		{name: "R33: java.ext.dirs", jvmConfig: "-Djava.ext.dirs=x\n", want: wr4NotRead},
		{name: "B3: java.ext.dirs, in the options file", jvmConfig: opt, extra: o("-Djava.ext.dirs=x\n"), want: wr4NotRead},
		{name: "B16: java.ext.dirs, then empty", jvmConfig: "-Djava.ext.dirs=x -Djava.ext.dirs=\n", want: wr4NotRead},
		{name: "B17: java.endorsed.dirs, then empty", jvmConfig: "-Djava.endorsed.dirs=x -Djava.endorsed.dirs=\n", want: wr4NotRead},
		// Controls: Maven 3.10.0 builds each with the pom's 1.
		{name: "R34: jdk.module.path", jvmConfig: "-Djdk.module.path=x\n", want: wr5One},
		{name: "B10: java.endorsed.dirs, empty", jvmConfig: "-Djava.endorsed.dirs=\n", want: wr5One},
		{name: "B15: java.ext.dirs, empty", jvmConfig: "-Djava.ext.dirs=\n", want: wr5One},
		{name: "B21: java.ext.dirs, no value", jvmConfig: "-Djava.ext.dirs\n", want: wr5One},
		{name: "B7: java.home of maven.config", mavenConfig: "-Djava.home=1.0\n", want: wr5One},
	})
}

// R5-M3: the note says why: the JVM does not start, or whether it does
// depends on the JDK.
func TestTheJDKDependentNoteSaysSo(t *testing.T) {
	for _, c := range []struct{ jvm, says string }{
		{"-Djava.security.manager=allow\n", "depends on the JDK"},
		{"-Djava.ext.dirs=x\n", "depends on the JDK"},
		{"-Djava.home=x\n", "is not a list of options the JVM starts with"},
	} {
		var log bytes.Buffer
		root := writeTree(t, map[string]string{"pom.xml": wr5Pom("", ""), ".mvn/jvm.config": c.jvm})
		w := NewWalk(root, slog.New(slog.NewTextHandler(&log, nil)))
		if got := w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps; len(got) != 1 || got[0].VersionReason != model.VersionReasonValueNotRead {
			t.Errorf("%q: rows %+v; want g:m withheld", c.jvm, got)
		}
		if !strings.Contains(log.String(), c.says) {
			t.Errorf("%q: the note does not say %q:\n%s", c.jvm, c.says, log.String())
		}
	}
}

// R5-M4: stdin.encoding is a property the JDK sets (25 and later): a
// property activation by it is the building machine's (R21a, R21x; R21n, the
// value, was withheld already).
func TestStdinEncodingIsTheMachines(t *testing.T) {
	wr5Check(t, []wr5Case{
		{name: "R21a: stdin.encoding", activation: wr5Prop("stdin.encoding", ""), want: wr5NotKnown},
		{name: "R21x: !stdin.encoding", activation: wr5Prop("!stdin.encoding", ""), want: wr5NotKnown},
		{name: "R21n: ${stdin.encoding}", version: "${stdin.encoding}", want: wr4NotRead},
	})
}

// R5-M5: when the JVM's properties are not known (an options file outside
// the clone, a pattern in a -D name), a -D of maven.config that refers to a
// name they may set may close a cycle through them, which Maven refuses
// (Jc, C7, C8, C9, C13): the build is not read. C14 is refused by Maven for
// its flags file x, which is not there (whole-chunk review 6, RV6-M2: until
// 0.29.314 it passed because -XX:Flags was taken for a source of
// properties; TestAFlagsFileOfTheCloneIsReadAsFlags pins the reason).
// Not a step: a session directory (C6) and a name the machine sets after
// jvm.config (C4, C10). C5 (the file sets the name to 1), C11 (a name the
// JDK may set again, as P08k) and C12 (no file the pattern matches) are
// withheld where Maven 3.10.0 builds them: the reader cannot tell them from
// a cycle without the file, the JVM or the shell's expansion it does not
// model.
func TestAReferenceTheJVMsUnknownPropertiesMayCloseWithholdsTheBuild(t *testing.T) {
	out := t.TempDir()
	outside := func(name, text string) string {
		path := filepath.Join(out, name)
		if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
		return "-XX:VMOptionsFile=" + path + "\n"
	}
	k := func(ref string) string { return "-Da=${" + ref + "}\n-Dv=2.0\n" }
	wr5Check(t, []wr5Case{
		{name: "Jc: -Db=${a} in a file outside", mavenConfig: k("b"), jvmConfig: outside("Jc", "-Db=${a}\n"), want: wr4NotRead},
		{name: "C7: env.X", mavenConfig: k("env.X"), jvmConfig: outside("C7", "-Denv.X=${a}\n"), want: wr4NotRead},
		{name: "C8: project.version", mavenConfig: k("project.version"), jvmConfig: outside("C8", "-Dproject.version=${a}\n"), want: wr4NotRead},
		{name: "C9: maven.version", mavenConfig: k("maven.version"), jvmConfig: outside("C9", "-Dmaven.version=${a}\n"), want: wr4NotRead},
		{name: "C13: a pattern in a -D name", mavenConfig: k("zb"), jvmConfig: "-Dz* -Dq=1\n", extra: map[string]string{"-Dzb=${a}": ""}, want: wr4NotRead},
		{name: "C14: -XX:Flags names no file", mavenConfig: k("b"), jvmConfig: "-XX:Flags=x\n", want: wr4NotRead},
		{name: "C5: decided, the file not read", mavenConfig: k("b"), jvmConfig: outside("C5", "-Db=1\n"), want: wr4NotRead},
		{name: "C11: decided, as P08k", mavenConfig: k("java.vm.version"), jvmConfig: outside("C11", "-Djava.vm.version=${a}\n"), want: wr4NotRead},
		{name: "C12: decided, the expansion not modelled", mavenConfig: k("zb"), jvmConfig: "-Dz* -Dq=1\n", want: wr4NotRead},
		// Controls: Maven 3.10.0 builds each with 2.0.
		{name: "C2: no reference", mavenConfig: "-Dv=2.0\n", jvmConfig: outside("C2", "-Db=${a}\n"), want: wr5Two},
		{name: "C3: a reference to a -D of maven.config", mavenConfig: "-Da=${v}\n-Dv=2.0\n", jvmConfig: outside("C3", "-Dv=${a}\n"), want: wr5Two},
		{name: "C4: java.version, set after", mavenConfig: k("java.version"), jvmConfig: outside("C4", "-Djava.version=${a}\n"), want: wr5Two},
		{name: "C6: a session directory", mavenConfig: k("session.topDirectory"), jvmConfig: outside("C6", "-Dsession.topDirectory=${a}\n"), want: wr5Two},
		{name: "C10: maven.home, set after", mavenConfig: k("maven.home"), jvmConfig: outside("C10", "-Dmaven.home=${a}\n"), want: wr5Two},
	})
}

// R5-M2: a pom that many roots build is read with each root's build, and a
// row is the one every build gives (mvnRootsFold). What is held while
// that is decided is one root's rows besides the merged context's and the
// first's, whatever the number of roots: inside the 1,024-context bound,
// 1,024 tops over one module of d rows held every root's rows (14.3 GB at
// d = 32,000). Measured when the last root's reading has been taken in (the
// live heap, after a collection), at d and 4d, for 1,024 tops and for 2: the
// growth from d to 4d may be a few times the two tops' growth, never the
// tops times it. The pom's own effective model in each root's build is not
// kept past its reading.
func TestAPomManyRootsBuildHoldsOneRootsRowsAtATime(t *testing.T) {
	live := func(tops, d int) uint64 {
		var mgmt, deps strings.Builder
		for i := 0; i < d; i++ {
			fmt.Fprintf(&mgmt, "<dependency><groupId>g</groupId><artifactId>d%d</artifactId><version>${pv}</version></dependency>", i)
			fmt.Fprintf(&deps, "<dependency><groupId>g</groupId><artifactId>d%d</artifactId></dependency>", i)
		}
		files := map[string]string{
			"p/pom.xml": hPom(hID("p"), "<packaging>pom</packaging>", hProps("pv", "1.0"), "<dependencyManagement><dependencies>"+mgmt.String()+"</dependencies></dependencyManagement>"),
			"m0/pom.xml": hChild("p", "../p/pom.xml", "m0", "<dependencies>"+deps.String()+"</dependencies>",
				"<profiles><profile><id>f</id><activation><file><exists>${project.rootDirectory}/marker</exists></file></activation><properties><pv>9.9.9</pv></properties></profile></profiles>"),
			"a/pom.xml": hRoot("a", hModules("../m0")),
		}
		for i := 0; i < tops; i++ {
			files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("t%d", i), hModules("../a"))
			files[fmt.Sprintf("t%d/marker", i)] = "x"
		}
		root := writeTree(t, files)
		var at uint64
		calls := 0
		mvnRootsTakenInHook = func() {
			calls++
			runtime.GC()
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			at = ms.HeapAlloc
		}
		t.Cleanup(func() { mvnRootsTakenInHook = nil })
		runtime.GC()
		var base runtime.MemStats
		runtime.ReadMemStats(&base)
		w := NewWalk(root, nil)
		path := filepath.Join(root, "m0", "pom.xml")
		got := w.Read(path, Options{}).Deps
		mvnRootsTakenInHook = nil
		read := 0
		for _, dep := range got {
			if !dep.ManagedEntry {
				read++
				if dep.Version != "9.9.9" {
					t.Fatalf("%d tops, d %d: %s=%s|%s; want 9.9.9 (every root gives it)", tops, d, dep.Name, dep.Version, dep.VersionReason)
				}
			}
		}
		if read != d || calls != 1 {
			t.Fatalf("%d tops, d %d: %d rows, the roots taken in %d times; want %d rows, once", tops, d, read, calls, d)
		}
		// The pom's effective model in each root's build is dropped.
		m := w.pom.model(path)
		kept := 0
		for key := range w.pom.effs {
			if key.m == m && key.role == mvnRoleBuild {
				kept++
			}
		}
		if kept > 1 {
			t.Errorf("%d tops, d %d: %d effective models of the pom kept; want the merged context's alone", tops, d, kept)
		}
		w.Close()
		if at < base.HeapAlloc {
			return 0
		}
		return at - base.HeapAlloc
	}
	const tops, d = 1024, 64
	growth := func(tops int) uint64 {
		small, large := live(tops, d), live(tops, 4*d)
		return large - min(large, small)
	}
	few, many := growth(2), growth(tops)
	t.Logf("growth from d=%d to %d: 2 tops %d bytes, %d tops %d bytes", d, 4*d, few, tops, many)
	if few == 0 || many > 4*few {
		t.Errorf("growth from d=%d to %d with %d tops is %d bytes, 2 tops' %d: what is held grows with the tops times the rows", d, 4*d, tops, many, few)
	}
}
