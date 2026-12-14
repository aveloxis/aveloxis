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

// Review 26, F-2: Maven resolves the references in a maven.config -D value
// when it starts, against the other -D options and then the JVM's
// properties, before any pom is read (probes F2 of batch 19); one to
// neither is left for the model; a JVM property's own value is not.
func TestADefineValueIsResolvedWhenMavenStarts(t *testing.T) {
	for _, c := range []struct {
		name, jvm, config, w, want string
	}{
		{"s01: a JVM property over the pom's", "-Dw=1.1\n", "-Dv=${w}\n", "1.0", "1.1"},
		{"another -D", "", "-Dw=2.1\n-Dv=${w}\n", "1.0", "2.1"},
		{"another -D after it", "", "-Dv=${w}\n-Dw=3.1\n", "1.0", "3.1"},
		{"the pom's only", "", "-Dv=${w}\n", "1.0", "1.0"},
		{"a -D over a JVM property", "-Dw=5.2\n", "-Dw=5.1\n-Dv=${w}\n", "1.0", "5.1"},
		{"part of the value", "-Dw=8\n", "-Dv=${w}.x\n", "1.0", "8.x"},
		{"through a JVM property's value", "-Dz=10.1 -Dw=${z}\n", "-Dv=${w}\n", "1.0", "10.1"},
		{"a JVM property's own value is not", "-Dw=7.1 -Dv=${w}\n", "", "1.0", "1.0"},
		{"a value of the model", "", "-Dv=${project.version}\n", "", "1"},
		{"a value of the machine", "", "-Dv=${java.version}\n", "1.0", "|" + model.VersionReasonValueNotRead},
	} {
		files := map[string]string{"pom.xml": hRoot("root", func() string {
			if c.w == "" {
				return ""
			}
			return hProps("w", c.w)
		}(), hDeps(r4dep("g", "m", "${v}")))}
		if c.jvm != "" {
			files[".mvn/jvm.config"] = c.jvm
		}
		if c.config != "" {
			files[".mvn/maven.config"] = c.config
		}
		want := "g:m=" + c.want
		if !strings.Contains(c.want, "|") {
			want += "|"
		}
		if got := r16Version(t, files, "pom.xml"); got != want {
			t.Errorf("%s: %s; want %s", c.name, got, want)
		}
	}
}

// Review 26, F-1: roots whose contexts differ only in a name a -D value
// refers to are not read as one (k01): their values differ.
func TestRootsThatDifferThroughADefineValueAreNotShared(t *testing.T) {
	files := map[string]string{
		"a/.mvn/maven.config": "-Dv=${w}\n-Dw=1.1\n", "a/pom.xml": hRoot("ra", hModules("../m")),
		"b/.mvn/maven.config": "-Dv=${w}\n-Dw=1.2\n", "b/pom.xml": hRoot("rb", hModules("../m")),
		"m/pom.xml": hPom(hID("m"), hDeps(r4dep("g", "m", "${v}"))),
	}
	for _, order := range [][]string{{"m/pom.xml"}, {"a/pom.xml", "b/pom.xml", "m/pom.xml"}} {
		if got := r19Read(t, files, order...)["m/pom.xml"]; got != "g:m=|"+model.VersionReasonValueNotRead {
			t.Errorf("read in the order %v: %s; want withheld", order, got)
		}
	}
	// F-10: roots whose settings files declare different repositories are
	// not one context either.
	files = map[string]string{
		"a/.mvn/maven.config": "-s\ns.xml\n", "a/s.xml": "<settings><profiles><profile><id>p</id><repositories><repository><id>x</id><url>https://a.example/r</url></repository></repositories></profile></profiles><activeProfiles><activeProfile>p</activeProfile></activeProfiles></settings>",
		"a/pom.xml":           hRoot("ra", hModules("../m")),
		"b/.mvn/maven.config": "-s\ns.xml\n", "b/s.xml": "<settings><profiles><profile><id>p</id><repositories><repository><id>x</id><url>https://b.example/r</url></repository></repositories></profile></profiles><activeProfiles><activeProfile>p</activeProfile></activeProfiles></settings>",
		"b/pom.xml": hRoot("rb", hModules("../m")),
		"m/pom.xml": hPom(hID("m"), hDeps(r4dep("g", "m", "1"))),
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	b := w.pom.buildOfPom(w.pom.model(filepath.Join(root, "m", "pom.xml")))
	if len(b.parts) == 2 && b.parts[0].sig == b.parts[1].sig {
		t.Errorf("two settings files with different repositories read as one context")
	}
}

// Review 26, F-3 and F-6: the ways of one branching are bounded together:
// many profiles of unknown state touching one place, each way long, cost
// no more than mvnWaySteps for all, and past it the answer is not known;
// on the shadow path and on the pom's own imports.
func TestTheWaysOfOneBranchingAreBoundedTogether(t *testing.T) {
	if mvnWaySteps != pomChainLimit*pomChainLimit {
		t.Fatalf("mvnWaySteps is %d; the bound is pomChainLimit squared", mvnWaySteps)
	}
	const ways, rest = 40, 60
	for _, shadow := range []bool{false, true} {
		var profs, imps strings.Builder
		files := map[string]string{"by/pom.xml": hRoot("by", hManaged(r4dep("g", "m", "1.0"))), "bx1/pom.xml": hPom("<groupId>t</groupId><artifactId>bx</artifactId><version>1</version><packaging>pom</packaging>")}
		mods := "<module>by</module><module>bx1</module>"
		imps.WriteString(r4import("t", "bx", "1"))
		for i := 0; i < rest; i++ {
			imps.WriteString(r4import("t", fmt.Sprintf("gone%d", i), "1"))
		}
		imps.WriteString(r4import("t", "by", "1"))
		for i := 0; i < ways; i++ {
			fmt.Fprintf(&profs, "<profile><id>j%d</id><activation><property><name>env.NOPE_%d</name></property></activation>%s</profile>", i, i,
				hManaged(r4import("t", "bx", fmt.Sprint(i+2))))
		}
		parent := hRoot("root", "<modules>"+mods+"<module>app</module></modules>", hManaged(imps.String()), "<profiles>"+profs.String()+"</profiles>")
		app := hChild("root", "", "app", hDeps(r4dep("g", "m", "")))
		if shadow {
			app = hChild("root", "", "app", hDeps(r4dep("g", "m", "")),
				hProfiles(hProfile("e", hProperty("env.NOPE_X", ""), hManaged("<dependency><groupId>t</groupId><artifactId>bx</artifactId><version>1</version><type>pom</type></dependency>"))))
		}
		files["pom.xml"], files["app/pom.xml"] = parent, app
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		w.SetPomSource(r23NotFound{})
		var rows []string
		for _, d := range w.Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
			if !d.ManagedEntry {
				rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
			}
		}
		// Every way gives 1.0 (by), but they are more than the bound
		// together: not known.
		if got := strings.Join(rows, " "); got != "g:m=|"+model.VersionReasonProfileNotDetermined {
			t.Errorf("shadow %v: %s; want given up", shadow, got)
		}
		if steps, bound := w.pom.importSteps, 2*mvnWaySteps+4*(rest+2); steps > bound {
			t.Errorf("shadow %v: %d import steps for one question; want at most %d", shadow, steps, bound)
		}
	}
}

// Review 26, F-7: a pom many roots build is read by root only while every
// context of the walk fits under the contexts a pom is read in, and with
// one root a context; else in its merged context (u01: roots that agree
// through -Pp or -Dv=2.0).
func TestReadingByRootStaysUnderTheContextBound(t *testing.T) {
	agree := func(n int, distinct bool) map[string]string {
		f := map[string]string{"m/pom.xml": hPom(hID("m"), hProps("v", "1.0"), hDeps(r4dep("g", "m", "${v}")), hProfiles(hProfile("p", "", hProps("v", "2.0"))))}
		for k := 0; k < n; k++ {
			x := ""
			if distinct {
				x = fmt.Sprintf("-Dx=%d\n", k)
			}
			ask := "-Pp\n"
			if k%2 == 1 {
				ask = "-Dv=2.0\n"
			}
			f[fmt.Sprintf("r%02d/pom.xml", k)] = hRoot(fmt.Sprintf("r%02d", k), hModules("../m"))
			f[fmt.Sprintf("r%02d/.mvn/maven.config", k)] = ask + x
		}
		return f
	}
	withheld := "g:m=|" + model.VersionReasonProfileNotDetermined
	for _, c := range []struct {
		name     string
		n        int
		distinct bool
		want     string
	}{
		{"30 roots, 31 contexts", 30, true, "g:m=2.0|"},
		{"31 roots, 32 contexts", 31, true, withheld},
		{"31 roots of two contexts", 31, false, "g:m=2.0|"},
		// Roots of one context are one reading (indexRoots keeps one root a
		// context), so 32 roots of two contexts are read twice.
		{"32 roots of two contexts", 32, false, "g:m=2.0|"},
	} {
		for _, order := range [][]string{{"m/pom.xml"}, {"r00/pom.xml", "m/pom.xml"}} {
			got := r19Read(t, agree(c.n, c.distinct), order...)["m/pom.xml"]
			if got != c.want && !(c.want == withheld && strings.HasPrefix(got, "g:m=|")) {
				t.Errorf("%s, read in the order %v: %s; want %s", c.name, order, got, c.want)
			}
		}
	}
}

// Review 26, F-4: an aggregator's module profiles are decided in the
// context of the build that reaches it (p04, p05: t asks q, a's q lists m;
// p06: a's own .mvn asks q, which t's build does not).
func TestAnAggregatorsModulesAreDecidedInTheRootsContext(t *testing.T) {
	agg := hRoot("agg", hProfiles(hProfile("q", "", hModules("../m"))))
	module := func(v string) string { return hPom(hID("m"), hProps("v", v), hDeps(r4dep("g", "m", "${v}"))) }
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"p04: t asks q, r does not", map[string]string{"t/.mvn/maven.config": "-Pq\n-Dv=4.1\n", "t/pom.xml": hRoot("rt", hModules("../a")), "a/pom.xml": agg,
			"r/pom.xml": hRoot("rr", hModules("../m")), "m/pom.xml": module("4.0")}, "g:m=|" + model.VersionReasonValueNotRead},
		{"p05: by a property", map[string]string{"t/.mvn/maven.config": "-Dy\n-Dv=5.1\n", "t/pom.xml": hRoot("rt", hModules("../a")),
			"a/pom.xml": hRoot("agg", hProfiles(hProfile("q", hProperty("y", ""), hModules("../m")))),
			"r/pom.xml": hRoot("rr", hModules("../m")), "m/pom.xml": module("5.0")}, "g:m=|" + model.VersionReasonValueNotRead},
		{"p06: a's own .mvn asks q; t does not", map[string]string{"a/.mvn/maven.config": "-Pq\n", "t/.mvn/maven.config": "-Dv=6.1\n", "t/pom.xml": hRoot("rt", hModules("../a")), "a/pom.xml": agg,
			"r/pom.xml": hRoot("rr", hModules("../m")), "m/pom.xml": module("6.0")}, "g:m=6.0|"},
	} {
		if got := r16Version(t, c.files, "m/pom.xml"); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
}
