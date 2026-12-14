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

// The whole-chunk review, round 3, of the Maven reader. Each case's want is
// Maven 3.10.0's answer, run offline (help:effective-pom) in the start
// directories the case names.

// wr3ManyTops is n aggregators r0000, r0001, ..., none with a .mvn, each
// listing ../m, and the pom m.
func wr3ManyTops(n int, m string) map[string]string {
	files := map[string]string{"m/pom.xml": m}
	for i := 0; i < n; i++ {
		s := fmt.Sprintf("r%04d", i)
		files[s+"/pom.xml"] = `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>` + s +
			`</artifactId><version>1</version><packaging>pom</packaging><modules><module>../m</module></modules></project>`
	}
	return files
}

// M3-1, reverted by whole-chunk review 4 (M4-1): tops with no .mvn and the
// same command line differ only in their fallback root directory (the
// start), which is part of each context's signature since whole-chunk
// review 2 (M2-1), and each is a context of its own for mvnRootContexts
// again, as in 0.29.310: round 3 counted the readings instead, and the
// parts of a pom were then bounded only by mvnRootEntries (16,384 tops over
// a pom of 1,000 dependencies held 6.4 GB). A pom more such tops list than
// mvnRootContexts is past the bound and withheld. Maven 3.10.0: d 1.0
// started in r0000, r0500, r1024 and r1029 (MANY1024, MANY1025, MANY): a
// known over-withholding past the bound, never a wrong version.
func TestManyTopsThatDifferOnlyInTheirStartAreEachAContextForTheBound(t *testing.T) {
	m := `<project><modelVersion>4.0.0</modelVersion><groupId>t</groupId><artifactId>m</artifactId><version>1</version>` +
		`<properties><v>1.0</v></properties><dependencies><dependency><groupId>g</groupId><artifactId>d</artifactId>` +
		`<version>${v}</version></dependency></dependencies></project>`
	for _, c := range []struct {
		n    int
		want string
		past bool
	}{
		{mvnRootContexts, "g:d=1.0|", false},
		{mvnRootContexts + 1, "g:d=|" + model.VersionReasonValueNotRead, true},
		{mvnRootContexts + 6, "g:d=|" + model.VersionReasonValueNotRead, true},
	} {
		files := wr3ManyTops(c.n, m)
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		var got string
		for _, d := range w.Read(filepath.Join(root, "m", "pom.xml"), Options{}).Deps {
			if !d.ManagedEntry {
				got += d.Name + "=" + d.Version + "|" + d.VersionReason
			}
		}
		if got != c.want {
			t.Errorf("%d tops with no .mvn listing m: %q; want %q", c.n, got, c.want)
		}
		if past := w.pom.rootsPast[filepath.Join(root, "m", "pom.xml")]; past != c.past {
			t.Errorf("%d tops with no .mvn listing m: past the bound %t; want %t", c.n, past, c.past)
		}
		if roots := len(w.pom.buildRoots[filepath.Join(root, "m", "pom.xml")]); !c.past && roots != c.n {
			t.Errorf("%d tops with no .mvn listing m: %d roots kept; want one a context (%d)", c.n, roots, c.n)
		}
	}
}

// M3-1 reverted (M4-1), the bound's edge: mvnRootContexts contexts of a pom
// are read, however few readings they make; one context more is past the
// bound (TestWhatTheRootIndexKeepsIsBounded). Tops t0 to t1023 each ask
// -Dx=i; u asks -Dx=0 from a .mvn of its own, the reading of t0 in a
// context of its own; v of every top is m's 1 (no top sets it). Maven
// 3.10.0: 1 started in t0, t1023 and u (EDGE); withheld past the bound.
func TestTheContextBoundCountsContexts(t *testing.T) {
	files := map[string]string{"m/pom.xml": hPom(hID("m"), hProps("v", "1"), hDeps(r4dep("g", "m", "${v}")))}
	for i := 0; i < mvnRootContexts; i++ {
		files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("t%d", i), hModules("../m"))
		files[fmt.Sprintf("t%d/.mvn/maven.config", i)] = fmt.Sprintf("-Dx=%d\n", i)
	}
	files["u/pom.xml"] = hRoot("u", hModules("../m"))
	files["u/.mvn/maven.config"] = "-Dx=0\n"
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	m := filepath.Join(root, "m", "pom.xml")
	var rows []string
	for _, d := range w.Read(m, Options{}).Deps {
		rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
	}
	if got := strings.Join(rows, " "); got != "g:m=|"+model.VersionReasonValueNotRead || !w.pom.rootsPast[m] {
		t.Errorf("%d readings in %d contexts: %q (past the bound: %t); want withheld and past", mvnRootContexts, mvnRootContexts+1, got, w.pom.rootsPast[m])
	}
}

// M3-1 reverted (M4-1), the other side: up to the bound, the contexts of
// those tops are kept apart (one root each), so a pom whose profile asks
// for ${project.rootDirectory} is decided by every one of them; past it the
// pom is withheld. Maven 3.10.0 over 1,025 tops (RM): a marker in r1024
// alone, 1.2.3 started in r0000 and 9.9.9 started in r1024; a marker in
// each (RMall), 9.9.9 started in r0000 and in r0517. The reader at
// mvnRootContexts tops (the last with a marker): withheld; with a marker in
// each, 9.9.9; one top more, withheld both ways.
func TestManyTopsKeepTheirOwnRootDirectoriesUpToTheContextBound(t *testing.T) {
	withMarkers := func(n int, each bool) map[string]string {
		last := fmt.Sprintf("r%04d", n-1)
		files := wr2RootTree(nil)
		for rel, text := range wr3ManyTops(n, files["m/pom.xml"]) {
			files[rel] = text
		}
		for i := 0; i < n; i++ {
			if s := fmt.Sprintf("r%04d", i); each || s == last {
				files[s+"/marker"] = "x"
			}
		}
		return files
	}
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"RM at the bound: a marker in the last top alone", withMarkers(mvnRootContexts, false), "g:m=|" + model.VersionReasonProfileNotDetermined},
		{"RMall at the bound: a marker in each top", withMarkers(mvnRootContexts, true), "g:m=9.9.9|"},
		{"RM past the bound", withMarkers(mvnRootContexts+1, false), notRead},
		{"RMall past the bound", withMarkers(mvnRootContexts+1, true), notRead},
	} {
		if got := r19Read(t, c.files, "m/pom.xml")["m/pom.xml"]; got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// M3-2: a jvm.config -D whose value the shell may expand (a pattern after
// its first character) or that holds the build's directory is set to a
// value of the machine, and was no step of a cycle; but what the mvn script
// hands the JVM holds the text written around the pattern (the shell leaves
// a pattern no file matches as written) and around the directory, and
// Maven resolves the references in it. Maven 3.10.0: Jb, Jd, Je, Jf, Jp, Jq
// and Js refused ("Detected the following recursive expression cycle");
// Jn, Jo and Jr 2.0.
func TestAJvmConfigValueTheShellExpandsIsStillAStepOfACycle(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	for _, c := range []struct {
		name, mavenConfig, jvmConfig, want string
	}{
		{"Jb: the reference before the pattern", "-Da=${b}\n-Dv=2.0\n", "-Db=${a}*\n", notRead},
		{"Je: the reference after the pattern", "-Da=${b}\n-Dv=2.0\n", "-Db=x*${a}\n", notRead},
		{"Jf: a pattern first, the value maybe empty", "-Da=${b}\n-Dv=2.0\n", "-Db=*${a}\n", notRead},
		{"Jp: through a JVM property the value names", "-Da=${b}\n-Dv=2.0\n", "-Db=${c}* -Dc=${a}\n", notRead},
		{"Js: a cycle of the JVM's that a -D reaches", "-Dv=${b}\n", "-Db=x*${c} -Dc=${b}\n", notRead},
		{"Jd: the reference before the build's directory", "-Da=${b}\n-Dv=2.0\n", "-Db=${a}${MAVEN_PROJECTBASEDIR}\n", notRead},
		{"Jq: the reference after the build's directory", "-Da=${b}\n-Dv=2.0\n", "-Db=${MAVEN_PROJECTBASEDIR}${a}\n", notRead},
		{"Jn: the pattern inside the reference", "-Da=${b}\n-Dv=2.0\n", "-Db=${a*}\n", "g:m=2.0|"},
		{"Jo: no reference", "-Da=${b}\n-Dv=2.0\n", "-Db=x*\n", "g:m=2.0|"},
		{"Jr: a later -D of the name stands", "-Da=${b}\n-Dv=2.0\n", "-Db=${a}* -Db=1\n", "g:m=2.0|"},
	} {
		if got := r19Read(t, wr2JTree(c.mavenConfig, c.jvmConfig), "pom.xml")["pom.xml"]; got != c.want {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}

// M3-2, the values kept: written holds, as the file writes them, the values
// of the names jvm.config leaves set but not known (a pattern, the build's
// directory), and of no other name (a known value, one a later -D sets
// again).
func TestJvmConfigKeepsTheValuesItDoesNotKnowAsWritten(t *testing.T) {
	_, unsure, setUnknown, written, _, verdict := mvnJVMConfig("-Db=${a}* -Dc=x${MAVEN_PROJECTBASEDIR}${y} -Dd=*${a} -De=1 -Df=${a}* -Df=2\n", nil)
	if verdict != mvnConfigRead {
		t.Fatalf("verdict %d", verdict)
	}
	want := map[string]string{"b": "${a}*", "c": "x" + mvnBaseDirMark + "${y}", "d": "*${a}"}
	if !reflect.DeepEqual(written, want) {
		t.Errorf("written %q; want %q", written, want)
	}
	if !setUnknown["b"] || !setUnknown["c"] || !unsure["d"] || setUnknown["f"] || unsure["f"] {
		t.Errorf("unsure %v, setUnknown %v", unsure, setUnknown)
	}
	// A build whose maven.config reaches one of them: the cycle, in the
	// order it refers.
	b := &mvnBuild{user: map[string]string{"a": "${c}", "y": "${a}"}, systemSetUnknown: map[string]bool{"c": true}}
	if got := strings.Join(b.resolveUserValues(map[string]string{"c": written["c"]}), " "); got != "a c y a" {
		t.Errorf("a -> c (jvm, set but not known) -> y -> a: cycle %q; want a c y a", got)
	}
	// A jvm.config whose JVM properties are not known (an option file this
	// reader does not read; -XX:Flags is none since 0.29.314, RV6-M2) gives
	// none: what it sets is the opaque step's, each name's last -D as
	// written (mvnJVMOpaque).
	if _, _, _, written, opaque, verdict := mvnJVMConfig("-Db=${a}* -XX:VMOptionsFile=x\n", nil); verdict != mvnConfigNotModelled || written != nil || opaque == nil || opaque.value("b") != "${a}*" {
		t.Errorf("a jvm.config not modelled: verdict %d, written %q, opaque %+v; want %d, none, and b as written", verdict, written, opaque, mvnConfigNotModelled)
	}
}
