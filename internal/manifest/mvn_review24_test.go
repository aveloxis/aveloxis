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

// Review 24, F1: an import a nearer entry may take the place of is asked
// with every way the place itself may be too: what another profile of
// unknown state puts there (k01: Maven 6.0 on this machine, 5.0 on one with
// an older JDK: not known).
func TestAMaybeShadowedImportIsAskedWithItsAlternatives(t *testing.T) {
	plain := "<dependency><groupId>t</groupId><artifactId>bx</artifactId><version>1</version><type>pom</type></dependency>"
	for _, c := range []struct{ two, want string }{
		{"6.0", "g:m=|" + model.VersionReasonProfileNotDetermined},
		{"5.0", "g:m=5.0|"},
	} {
		files := map[string]string{
			"pom.xml": hRoot("root", hModules("bx1", "bx2", "by", "m"), hManaged(r4import("t", "bx", "1"), r4import("t", "by", "1")),
				hProfiles(hProfile("j", "<jdk>[11,)</jdk>", hManaged(r4import("t", "bx", "2"))))),
			"bx1/pom.xml": hPom("<groupId>t</groupId><artifactId>bx</artifactId><version>1</version><packaging>pom</packaging>", hManaged(r4dep("g", "m", "5.0"))),
			"bx2/pom.xml": hPom("<groupId>t</groupId><artifactId>bx</artifactId><version>2</version><packaging>pom</packaging>", hManaged(r4dep("g", "m", c.two))),
			"by/pom.xml":  hRoot("by", hManaged(r4dep("g", "m", "5.0"))),
			"m/pom.xml": hChild("root", "", "m", hDeps(r4dep("g", "m", "")),
				hProfiles(hProfile("e", hProperty("env.AVX_NOPE_24", ""), hManaged(plain)))),
		}
		if got := r16Version(t, files, "m/pom.xml"); got != c.want {
			t.Errorf("bx:2 manages %s: %s; want %s", c.two, got, c.want)
		}
	}
}

// Review 24, F4: a question asks no more than mvnBranchings imports each
// way, and a way that looks at more than mvnWaySteps imports is given up.
func TestTheBranchingBoundsHold(t *testing.T) {
	// Many uncertain imports whose ways differ (the pom's own BOM manages
	// nothing; its alternative is had by no repository): each asked each
	// way over the rest, mvnBranchings of them at most.
	const n = 200
	var imps, profs strings.Builder
	files := map[string]string{}
	mods := ""
	for i := 0; i < n; i++ {
		imps.WriteString(r4import("t", fmt.Sprintf("b%d", i), "1"))
		fmt.Fprintf(&profs, "<profile><id>j%d</id><activation><jdk>[11,)</jdk></activation>%s</profile>", i, hManaged(r4import("t", fmt.Sprintf("b%d", i), "2")))
		files[fmt.Sprintf("b%d/pom.xml", i)] = hRoot(fmt.Sprintf("b%d", i))
		mods += fmt.Sprintf("<module>b%d</module>", i)
	}
	files["pom.xml"] = hRoot("root", "<modules>"+mods+"</modules>", hManaged(imps.String()), hDeps(r4dep("g", "m", "")), "<profiles>"+profs.String()+"</profiles>")
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	w.SetPomSource(failingPomSource{})
	w.Read(filepath.Join(root, "pom.xml"), Options{})
	if steps, bound := w.pom.importSteps, 2*mvnBranchings*n+4*n; steps > bound {
		t.Errorf("%d uncertain imports: %d import steps for one question; want at most %d", n, steps, bound)
	}
	// One uncertain import before more than mvnWaySteps others, both ways
	// giving the same: the ways are given up, not answered.
	var many strings.Builder
	many.WriteString(r4import("t", "bx", "1"))
	for i := 0; i <= mvnWaySteps; i++ {
		many.WriteString(r4import("t", fmt.Sprintf("gone%d", i), "1"))
	}
	many.WriteString(r4import("t", "by", "1"))
	files = map[string]string{
		"by/pom.xml": hRoot("by", hManaged(r4dep("g", "m", "1.0"))),
		"pom.xml": hRoot("root", hModules("bx1", "bx2", "by"), hManaged(many.String()), hDeps(r4dep("g", "m", "")),
			hProfiles(hProfile("j", "<jdk>[11,)</jdk>", hManaged(r4import("t", "bx", "2"))))),
		"bx1/pom.xml": hPom("<groupId>t</groupId><artifactId>bx</artifactId><version>1</version><packaging>pom</packaging>"),
		"bx2/pom.xml": hPom("<groupId>t</groupId><artifactId>bx</artifactId><version>2</version><packaging>pom</packaging>"),
	}
	if got := r15Rows(t, files, "pom.xml", r23NotFound{}); got != "g:m=|"+model.VersionReasonProfileNotDetermined {
		t.Errorf("ways past mvnWaySteps: %s; want given up (not known)", got)
	}
}

// mvnRowsOfRoots is the fold of each root's reading (mvnRootsFold), given
// at once.
func mvnRowsOfRoots(merged []stagedRow, each [][]stagedRow) []stagedRow {
	var fold mvnRootsFold
	for _, rows := range each {
		fold.add(rows)
	}
	return fold.rows(merged)
}

// Review 24, F5: where the roots' readings differ, a version the merged
// context gives is withheld.
func TestRowsTheRootsDisagreeOnAreWithheld(t *testing.T) {
	row := func(v, why string) stagedRow {
		r := stagedRow{}
		r.dep.Name, r.dep.Version, r.dep.VersionReason, r.dep.Requirement = "g:m", v, why, "g:m:"+v
		return r
	}
	got := mvnRowsOfRoots([]stagedRow{row("1", "")}, [][]stagedRow{{row("1", "")}, {row("2", "")}})
	if got[0].dep.Version != "" || got[0].dep.VersionReason != model.VersionReasonValueNotRead {
		t.Errorf("roots 1 and 2, merged 1: %+v; want withheld", got[0].dep)
	}
	got = mvnRowsOfRoots([]stagedRow{row("", model.VersionReasonProfileNotDetermined)}, [][]stagedRow{{row("3", "")}, {row("3", "")}})
	if got[0].dep.Version != "3" {
		t.Errorf("roots agree on 3: %+v", got[0].dep)
	}
}

// Review 24, F6: a root that lists the module only in a profile whose
// state is not known may build it: the value is compared with its build's,
// and withheld where they differ (r20).
func TestARootThatMayListTheModuleIsCompared(t *testing.T) {
	module := hPom(hID("m"), hProps("v", "8.0"), hDeps(r4dep("g", "m", "${v}")))
	for _, c := range []struct{ va, want string }{
		{"8.1", "g:m=|" + model.VersionReasonValueNotRead},
		{"8.0", "g:m=8.0|"},
	} {
		files := map[string]string{
			"a/.mvn/maven.config": "-Dv=" + c.va + "\n",
			"a/pom.xml":           hRoot("ra", hProfiles(hProfile("j", "<jdk>[11,)</jdk>", hModules("../m")))),
			"b/pom.xml":           hRoot("rb", hModules("../m")),
			"m/pom.xml":           module,
		}
		for _, order := range [][]string{{"m/pom.xml"}, {"a/pom.xml", "b/pom.xml", "m/pom.xml"}} {
			if got := r19Read(t, files, order...)["m/pom.xml"]; got != c.want {
				t.Errorf("a gives %s, read in the order %v: %s; want %s", c.va, order, got, c.want)
			}
		}
	}
}

// Review 24, F7: the OPTION=value forms the JVM refuses, and --source.
func TestJVMConfigEqualsForms(t *testing.T) {
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	set := hProperty("x", "")
	for jvm, want := range map[string]string{
		"--module-path=-x -Dx=1\n":          "g:m=9|",
		"--class-path=-x -Dx=1\n":           "g:m=9|",
		"--upgrade-module-path=-x -Dx=1\n":  "g:m=9|",
		"--enable-native-access=-x -Dx=1\n": "g:m=9|",
		"--add-modules=-x -Dx=1\n":          notRead,
		"--limit-modules=-x -Dx=1\n":        notRead,
		"--add-opens=-x -Dx=1\n":            notRead,
		"--patch-module=-x -Dx=1\n":         notRead,
		"-cp=-x -Dx=1\n":                    notRead,
		"--source=21 -Dx=1\n":               notRead,
		"--source 21 -Dx=1\n":               notRead,
		"--add-modules=ALL-DEFAULT -Dx=1\n": "g:m=9|",
	} {
		files := map[string]string{"pom.xml": r16Profiled(set), ".mvn/jvm.config": jvm}
		if got := r16Version(t, files, "pom.xml"); got != want {
			t.Errorf("%q: %s; want %s", jvm, got, want)
		}
	}
}
