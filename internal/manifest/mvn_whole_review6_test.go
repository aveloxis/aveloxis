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
	"time"
)

// The whole-chunk review, round 6, of the Maven reader. Each case's want is
// Maven 3.10.0's answer, run offline (help:effective-pom) on the JDK the
// harness runs (27.0.1.0.3), or the reader's withholding where that answer
// rests on what the reader cannot see; the case names are the review's (O,
// F, Q, M) and fixM6's (P, X, E, C).

// wr6Outside writes a file outside the clone and gives its path.
func wr6Outside(t *testing.T, dir, name, text string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// RV6-M1: when the JVM's properties are not all known (an options file
// outside the clone, a pattern in a -D name), a reference of a -D of
// maven.config is a step of a possible cycle only when a source the reader
// does not read may set the name after jvm.config's last -D of it. Not a
// step: a name jvm.config sets after the last such source (the JVM takes the
// last -D of a name: O1, O1b, P04, P09, P10), and a name no pattern's literal
// start can make (-Dz* makes names that begin with z: O2, O2b, O3, O10,
// P03); -XX:Flags is no source of properties at all (F3). A cycle through
// what jvm.config sets after the sources is still one (P01, P08), and so is
// a name a source may set (O1c, O5, O6, O11, O12, P02). P05, P06 and P07
// are withheld where Maven 3.10.0 builds them: a file of the start directory
// the pattern matches would close the cycle (P02 shows it), and the reader
// does not look for one.
func TestAReferenceNoUnreadSourceCanSetIsNoStep(t *testing.T) {
	out := t.TempDir()
	opts := func(name, text string) string {
		return "-XX:VMOptionsFile=" + wr6Outside(t, out, name, text)
	}
	k := func(ref string) string { return "-Da=${" + ref + "}\n-Dv=2.0\n" }
	file := func(name string) map[string]string { return map[string]string{name: ""} }
	clone := map[string]string{".mvn/o": "-Dq=1\n"}
	wr5Check(t, []wr5Case{
		// Maven 3.10.0 builds each with 2.0.
		{name: "O1: -Db=1 after a file outside that sets b", mavenConfig: k("b"), jvmConfig: opts("O1", "-Db=${a}\n") + " -Db=1\n", want: wr5Two},
		{name: "O1b: -Db=1 after a file outside", mavenConfig: k("b"), jvmConfig: opts("O1b", "-Dq=1\n") + " -Db=1\n", want: wr5Two},
		{name: "O2: -Dz* cannot make b", mavenConfig: k("b"), jvmConfig: "-Dz* -Dq=1\n", want: wr5Two},
		{name: "O2b: -Dz* cannot make b, a file matches it", mavenConfig: k("b"), jvmConfig: "-Dz* -Dq=1\n", extra: file("-Dzb=${a}"), want: wr5Two},
		{name: "O3: -Dz* then -Db=1", mavenConfig: k("b"), jvmConfig: "-Dz* -Db=1\n", extra: file("-Dzb=${a}"), want: wr5Two},
		{name: "O10: an options file of the clone, then -Dz*", mavenConfig: k("b"), jvmConfig: "-XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o -Dz*\n", extra: clone, want: wr5Two},
		{name: "F3: -XX:Flags sets no property", mavenConfig: k("b"), jvmConfig: "-XX:Flags=${MAVEN_PROJECTBASEDIR}/.mvn/fl\n", extra: map[string]string{".mvn/fl": "+UseSerialGC\n"}, want: wr5Two},
		{name: "P03: -Dz* cannot make q, which b refers to", mavenConfig: k("b"), jvmConfig: "-Dz* -Db=${q}\n", want: wr5Two},
		{name: "P04: -D* then -Db=1", mavenConfig: k("b"), jvmConfig: "-D* -Db=1\n", want: wr5Two},
		{name: "P09: -Dz*, then an options file of the clone", mavenConfig: k("b"), jvmConfig: "-Dz* -XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o\n", extra: map[string]string{".mvn/o": "-Db=1\n"}, want: wr5Two},
		{name: "P10: -Db*, then an options file of the clone that sets b", mavenConfig: k("b"), jvmConfig: "-Db* -XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o\n", extra: map[string]string{".mvn/o": "-Db=1\n"}, want: wr5Two},
		// Maven 3.10.0 refuses each.
		{name: "O1c: -Db=1 before a file outside that sets b", mavenConfig: k("b"), jvmConfig: "-Db=1 " + opts("O1c", "-Db=${a}\n") + "\n", want: wr4NotRead},
		{name: "O5", mavenConfig: "-Da=x${b}y\n-Dv=2.0\n", jvmConfig: opts("O5", "-Db=${a}\n") + "\n", want: wr4NotRead},
		{name: "O6", mavenConfig: "-Da=${b}\n-Db=${c}\n-Dv=2.0\n", jvmConfig: opts("O6", "-Dc=${a}\n") + "\n", want: wr4NotRead},
		{name: "O11", mavenConfig: k("guice_custom_class_loading"), jvmConfig: opts("O11", "-Dguice_custom_class_loading=${a}\n") + "\n", want: wr4NotRead},
		{name: "O12", mavenConfig: k("b"), jvmConfig: opts("O12", "-Db=${a}\n") + "\n", want: wr4NotRead},
		{name: "P01: a cycle through -Db after the file", mavenConfig: k("b"), jvmConfig: "-XX:VMOptionsFile=" + filepath.Join(out, "none") + " -Db=${a}\n", want: wr4NotRead},
		{name: "P02: -Dz* makes zq, which b refers to", mavenConfig: k("b"), jvmConfig: "-Dz* -Db=${zq}\n", extra: file("-Dzq=${a}"), want: wr4NotRead},
		{name: "P08: a cycle through two -D after -Dz*", mavenConfig: k("b"), jvmConfig: "-Dz* -Db=${c} -Dc=${a}\n", want: wr4NotRead},
		// Maven 3.10.0 builds each with 2.0; withheld (decided above).
		{name: "P05: -Db=1, then -D*", mavenConfig: k("b"), jvmConfig: "-Db=1 -D*\n", want: wr4NotRead},
		{name: "P06: -Db* may make b", mavenConfig: k("b"), jvmConfig: "-Db* -Dq=1\n", want: wr4NotRead},
		{name: "P07: -Dz* may make zq, which b refers to", mavenConfig: k("b"), jvmConfig: "-Dz* -Db=${zq}\n", want: wr4NotRead},
	})
}

// wr6Log reads pom.xml of files and gives its rows and the log.
func wr6Log(t *testing.T, files map[string]string) (string, string) {
	t.Helper()
	var log bytes.Buffer
	root := writeTree(t, files)
	w := NewWalk(root, slog.New(slog.NewTextHandler(&log, nil)))
	var rows []string
	for _, d := range w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		if !d.ManagedEntry {
			rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
		}
	}
	return strings.Join(rows, " "), log.String()
}

// RV6-M2: a flags file that jvm.config names with -XX:Flags holds flags,
// never a property, and the JVM reads it before it starts. One of the clone
// is read as the JVM reads it (the JDK's settings-file reader: white space
// separates the words, a # in white space begins a comment to the end of
// the line, a quote inside a word takes everything to the next quote of its
// kind and is dropped, a quote that begins a word is a character): Maven
// does not start when it is not there (F1, F2, X10, X11), holds a word that
// is no flag (F4, X04, X05, X08, X15, X32), or selects two collectors (X07,
// X19). One that switches off the collector the machine would choose, and
// none on, is refused on a machine that would choose it (X46 here; X13 and
// X20 build here, and are refused where Serial is the machine's choice):
// withheld. The last -XX:Flags is the one read (X09, X10); in an options file
// ${MAVEN_PROJECTBASEDIR} is not replaced (X16). A word this reader does not
// know every JVM takes withholds the build (X18: a flag with a value; X37:
// a flag of 64-bit JVMs alone; X33: a flag beside
// -XX:+IgnoreUnrecognizedVMOptions; Maven builds each here), and so does a flags file
// outside the clone (O9 builds, F5 is refused: what it holds decides) and a
// directory (X12, which the JVM reads as an empty file).
func TestAFlagsFileOfTheCloneIsReadAsFlags(t *testing.T) {
	out := t.TempDir()
	fl := "-XX:Flags=${MAVEN_PROJECTBASEDIR}/.mvn/fl\n"
	flags := func(text string) map[string]string { return map[string]string{".mvn/fl": text} }
	k := "-Da=${b}\n-Dv=2.0\n"
	wr5Check(t, []wr5Case{
		// Maven 3.10.0 builds each with 1 (2.0 for X26).
		{name: "X01: empty", jvmConfig: fl, extra: flags(""), want: wr5One},
		{name: "X02: a comment", jvmConfig: fl, extra: flags("# c\n\n"), want: wr5One},
		{name: "X03: +UseSerialGC", jvmConfig: fl, extra: flags("+UseSerialGC\n"), want: wr5One},
		{name: "X06: twice", jvmConfig: fl, extra: flags("+UseSerialGC +UseSerialGC\n"), want: wr5One},
		{name: "X09: the last -XX:Flags is read", jvmConfig: "-XX:Flags=none " + fl, extra: flags("+UseSerialGC\n"), want: wr5One},
		{name: "X14: +UnlockDiagnosticVMOptions", jvmConfig: fl, extra: flags("+UnlockDiagnosticVMOptions\n"), want: wr5One},
		{name: "X16b: named in an options file of the clone", jvmConfig: "-XX:VMOptionsFile=.mvn/o\n", extra: map[string]string{".mvn/o": "-XX:Flags=.mvn/fl\n", ".mvn/fl": "+UseSerialGC\n"}, want: wr5One},
		{name: "X17: the same collector on the command line", jvmConfig: fl + "-XX:+UseSerialGC\n", extra: flags("+UseSerialGC\n"), want: wr5One},
		{name: "X21: relative to the start directory", jvmConfig: "-XX:Flags=.mvn/fl\n", extra: flags("+UseSerialGC\n"), want: wr5One},
		{name: "X22: a comment after a word", jvmConfig: fl, extra: flags("+UseSerialGC # c\n"), want: wr5One},
		{name: "X23: a commented word", jvmConfig: fl, extra: flags("#+BogusFlag\n+UseSerialGC\n"), want: wr5One},
		{name: "X24: +UseG1GC", jvmConfig: fl, extra: flags("+UseG1GC\n"), want: wr5One},
		{name: "X25: the same collector on the command line", jvmConfig: fl + "-XX:+UseG1GC\n", extra: flags("+UseG1GC\n"), want: wr5One},
		{name: "X26: a reference", mavenConfig: k, jvmConfig: fl, extra: flags("+UseSerialGC\n"), want: wr5Two},
		{name: "X34: a carriage return", jvmConfig: fl, extra: flags("+UseSerialGC\r\n"), want: wr5One},
		{name: "X35: one off, another on", jvmConfig: fl + "-XX:+UseParallelGC\n", extra: flags("-UseSerialGC\n"), want: wr5One},
		{name: "X36: a tab, no line end", jvmConfig: fl, extra: flags("+UseSerialGC\t+UseSerialGC"), want: wr5One},
		{name: "X48: the other flags, off", jvmConfig: fl, extra: flags("-HeapDumpOnOutOfMemoryError -AlwaysPreTouch -UnlockDiagnosticVMOptions -UnlockExperimentalVMOptions\n"), want: wr5One},
		{name: "X49: the other flags, on", jvmConfig: fl, extra: flags("+HeapDumpOnOutOfMemoryError +AlwaysPreTouch +UnlockDiagnosticVMOptions +UnlockExperimentalVMOptions\n"), want: wr5One},
		{name: "X50: the command line's collector", jvmConfig: fl + "-XX:-UseParallelGC -XX:+UseG1GC\n", extra: flags("+UseParallelGC\n"), want: wr5One},
		{name: "X31: -TieredCompilation", jvmConfig: fl, extra: flags("-TieredCompilation\n"), want: wr5One},
		{name: "X38: +UseNUMA", jvmConfig: fl, extra: flags("+UseNUMA\n"), want: wr5One},
		{name: "X39: +TieredCompilation", jvmConfig: fl, extra: flags("+TieredCompilation\n"), want: wr5One},
		{name: "X51: the file's last word of a name", jvmConfig: fl + "-XX:+UseParallelGC\n", extra: flags("+UseG1GC -UseG1GC\n"), want: wr5One},
		{name: "X41: a quote inside a word", jvmConfig: fl, extra: flags("+Use'Serial'GC\n"), want: wr5One},
		// Maven 3.10.0 refuses each.
		{name: "F1: no such file", jvmConfig: "-XX:Flags=x\n", want: wr4NotRead},
		{name: "F2: no such file", mavenConfig: "-Dv=2.0\n", jvmConfig: "-XX:Flags=x\n", want: wr4NotRead},
		{name: "F4: a property is no flag", jvmConfig: fl, extra: flags("Db=1\n"), want: wr4NotRead},
		{name: "X04: -Dfoo=bar", jvmConfig: fl, extra: flags("-Dfoo=bar\n"), want: wr4NotRead},
		{name: "X05: a flag with no sign", jvmConfig: fl, extra: flags("UseSerialGC\n"), want: wr4NotRead},
		{name: "X07: another collector on the command line", jvmConfig: fl + "-XX:+UseG1GC\n", extra: flags("+UseSerialGC\n"), want: wr4NotRead},
		{name: "X08: a quote that begins a word", jvmConfig: fl, extra: flags("\"+UseSerialGC\"\n"), want: wr4NotRead},
		{name: "X10: the last names no file", jvmConfig: strings.TrimSuffix(fl, "\n") + " -XX:Flags=none\n", extra: flags("+UseSerialGC\n"), want: wr4NotRead},
		{name: "X11: an empty name", jvmConfig: "-XX:Flags=\n", want: wr4NotRead},
		{name: "X15: no such flag", jvmConfig: fl, extra: flags("+BogusFlag\n"), want: wr4NotRead},
		{name: "X16: an options file does not replace the build directory", jvmConfig: "-XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o\n", extra: map[string]string{".mvn/o": "-XX:Flags=${MAVEN_PROJECTBASEDIR}/.mvn/fl\n", ".mvn/fl": "+UseSerialGC\n"}, want: wr4NotRead},
		{name: "X19: two collectors", jvmConfig: fl, extra: flags("+UseSerialGC +UseG1GC\n"), want: wr4NotRead},
		{name: "X46: the machine's collector off, none on", jvmConfig: fl, extra: flags("-UseG1GC\n"), want: wr4NotRead},
		{name: "X32: an unmatched quote that begins a word", jvmConfig: fl, extra: flags("'+UseSerialGC\n"), want: wr4NotRead},
		{name: "X42: a pattern in the name (the shell matches the whole word)", jvmConfig: "-XX:Flags=${MAVEN_PROJECTBASEDIR}/.mvn/f*\n", extra: flags("+UseSerialGC\n"), want: wr4NotRead},
		{name: "F5: outside the clone, no flag", mavenConfig: k, jvmConfig: "-XX:Flags=" + wr6Outside(t, out, "F5", "Db=${a}\n") + "\n", want: wr4NotRead},
		// Maven 3.10.0 builds each; withheld (decided above).
		{name: "O9: outside the clone", mavenConfig: k, jvmConfig: "-XX:Flags=" + wr6Outside(t, out, "O9", "+UseSerialGC\n") + "\n", want: wr4NotRead},
		{name: "X13: no collector on, one off", jvmConfig: fl, extra: flags("-UseSerialGC\n"), want: wr4NotRead},
		{name: "X20: no collector on, one off", jvmConfig: fl + "-XX:-UseSerialGC\n", extra: flags("+UseSerialGC\n"), want: wr4NotRead},
		{name: "X12: a directory", jvmConfig: "-XX:Flags=${MAVEN_PROJECTBASEDIR}/.mvn\n", want: wr4NotRead},
		{name: "X18: a flag with a value", jvmConfig: fl, extra: flags("MaxHeapSize=64m\n"), want: wr4NotRead},
		{name: "X37: a flag of 64-bit JVMs alone", jvmConfig: fl, extra: flags("+UseCompressedOops\n"), want: wr4NotRead},
		{name: "X33: a flag this reader does not know", jvmConfig: fl + "-XX:+IgnoreUnrecognizedVMOptions\n", extra: flags("+BogusFlag\n"), want: wr4NotRead},
	})
	// The build is withheld for the flags file, and the log says so (fixM5's
	// C14 passed because -XX:Flags was taken for a source of properties).
	rows, log := wr6Log(t, wr4Tree("-Da=${b}\n-Dv=2.0\n", "-XX:Flags=x\n", "", nil))
	if rows != wr4NotRead || !strings.Contains(log, "-XX:Flags") || strings.Contains(log, "may refer back") {
		t.Errorf("C14: %q; want %q, and the log naming the flags file, not a cycle:\n%s", rows, wr4NotRead, log)
	}
}

// RV6-L1: the JVM takes java.ext.dirs and java.endorsed.dirs written empty,
// and written as two double quotes (jvm.config's words reach the JVM with
// their quotes: E01, E07, Q1; an options file takes a quoted pair, E14,
// E15): the JVM starts on every JDK, and the property is set, to the two
// quotes, which Maven refuses in a version (E17, E18, E21); the reader does
// not check a version's characters, so a row that rests on it is withheld.
// Any other value is refused by JDK 9 and later (E02 to E06, E08 to E13).
func TestAnExtDirsOfTwoQuotesIsTaken(t *testing.T) {
	q := `""`
	opts := func(text string) map[string]string { return map[string]string{".mvn/o": text} }
	wr5Check(t, []wr5Case{
		{name: "Q1/E01", jvmConfig: "-Djava.ext.dirs=" + q + "\n", want: wr5One},
		{name: "E07", jvmConfig: "-Djava.endorsed.dirs=" + q + "\n", want: wr5One},
		{name: "E14", jvmConfig: "-XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o\n", extra: opts("-Djava.ext.dirs='" + q + "'\n"), want: wr5One},
		{name: "E15", jvmConfig: "-XX:VMOptionsFile=${MAVEN_PROJECTBASEDIR}/.mvn/o\n", extra: opts("-Djava.endorsed.dirs='" + q + "'\n"), want: wr5One},
		{name: "E19: set", jvmConfig: "-Djava.ext.dirs=" + q + "\n", activation: wr5Prop("java.ext.dirs", ""), want: wr5Profile},
		{name: "E17: the version", jvmConfig: "-Djava.ext.dirs=" + q + "\n", version: "${java.ext.dirs}", want: wr4NotRead},
		{name: "E18: the version", jvmConfig: "-Djava.endorsed.dirs=" + q + "\n", version: "${java.endorsed.dirs}", want: wr4NotRead},
		{name: "E21: in a version", jvmConfig: "-Djava.ext.dirs=" + q + "\n", version: "x${java.ext.dirs}y", want: wr4NotRead},
		// JDK 9 and later refuse each.
		{name: "E02", jvmConfig: "-Djava.ext.dirs=''\n", want: wr4NotRead},
		{name: "E03", jvmConfig: "-Djava.ext.dirs=" + q + q + "\n", want: wr4NotRead},
		{name: "E04", jvmConfig: "-Djava.ext.dirs=\"x\"\n", want: wr4NotRead},
		{name: "E06", jvmConfig: "-Djava.ext.dirs=" + q + "x\n", want: wr4NotRead},
		{name: "E08", jvmConfig: "-Djava.endorsed.dirs=''\n", want: wr4NotRead},
		{name: "E12", jvmConfig: "-Djava.ext.dirs=" + q + " -Djava.ext.dirs=x\n", want: wr4NotRead},
		{name: "E13", jvmConfig: "-Djava.ext.dirs=x -Djava.ext.dirs=" + q + "\n", want: wr4NotRead},
	})
}

// RV6-I1: Maven's launcher sets maven.conf on every machine (m2.conf), so a
// profile activated by its presence is on (M17, C01), one by its absence off
// (C02).
func TestMavenConfIsAlwaysSet(t *testing.T) {
	wr5Check(t, []wr5Case{
		{name: "M17/C01: maven.conf", activation: wr5Prop("maven.conf", ""), want: wr5Profile},
		{name: "C02: !maven.conf", activation: wr5Prop("!maven.conf", ""), want: wr5One},
	})
}

// Standing rule 1 (round 6): the opaque step's reach is one pass over the
// names jvm.config and maven.config write and the sources jvm.config does
// not read, sorted once: O(n log n) in their bytes. Hostile shapes inside
// the build-file bound: many patterns whose literal starts are prefixes of
// one another and of long references (8 MB of patterns and 4 MB of
// references: a scan of every pattern per reference is about 10^10 byte
// comparisons), and 300,000 -D options after an unread source, each one a
// reference of maven.config reaches. Each reads within the bound probes' time, and the heap it peaks at
// is a small multiple of its files'.
func TestTheOpaqueReachIsBoundedInWork(t *testing.T) {
	type shape struct {
		name             string
		jvm, mavenConfig string
	}
	const n = 4000
	long := strings.Repeat("z", n)
	var nested, refs, after, many strings.Builder
	for i := 1; i <= n; i++ {
		fmt.Fprintf(&nested, "-D%s* ", long[:i])
		if i <= n/4 {
			fmt.Fprintf(&refs, "-Da%d=${%s%d}\n", i, long, i)
		}
	}
	for i := 1; i <= 75*n; i++ {
		fmt.Fprintf(&after, "-Db%d=${c%d} ", i, i)
		fmt.Fprintf(&many, "-Da%d=${b%d}\n", i, i)
	}
	shapes := []shape{
		{"nested patterns, long references", nested.String() + "\n", refs.String() + "-Dv=2.0\n"},
		{"many -D after an unread source", "-D* " + after.String() + "\n", many.String() + "-Dv=2.0\n"},
	}
	for _, s := range shapes {
		files := wr4Tree(s.mavenConfig, s.jvm, "", nil)
		files["pom.xml"] = wr5Pom("", "")
		root := writeTree(t, files)
		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		start := time.Now()
		// A hang deadline only without the race detector: under it this read
		// takes about 3 s locally, several times that on a shared CI runner,
		// and go test's own -timeout is the backstop (0.29.332).
		deadline := 20 * time.Second
		if raceEnabled {
			deadline = 0
		}
		got := readWithin(t, root, "pom.xml", deadline)
		took := time.Since(start)
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		size := len(s.jvm) + len(s.mavenConfig)
		alloc := after.TotalAlloc - before.TotalAlloc
		t.Logf("%s: %d bytes of config, %s, %d bytes allocated", s.name, size, took, alloc)
		if len(got) != 1 {
			t.Fatalf("%s: rows %+v", s.name, got)
		}
		if alloc > uint64(64*size)+(64<<20) {
			t.Errorf("%s: %d bytes allocated for %d bytes of config", s.name, alloc, size)
		}
	}
}
