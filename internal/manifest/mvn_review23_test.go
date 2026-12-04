// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"bytes"
	"fmt"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// r23Import is an import of h:a:v.
func r23Import(a string, v int) string {
	return fmt.Sprintf(`<dependency><groupId>h</groupId><artifactId>%s</artifactId><version>%d</version><type>pom</type><scope>import</scope></dependency>`, a, v)
}

// Review 23, H2 and L1: a question asks an uncertain import each way once,
// among the imports of its own pom, and never again below or inside a way:
// a chain of BOMs each with an alternative import, and a pom of many
// uncertain imports, cost a question steps in the number of imports, not
// two to the power of it (the reviewer's shape: 205 s for one walk).
func TestAnImportIsAskedEachWayOncePerQuestion(t *testing.T) {
	const n = 12
	alt := func(i int) string {
		return hProfiles(hProfile("j", "<jdk>[11,)</jdk>", hManaged(r23Import(fmt.Sprintf("n%d", i), 2))))
	}
	for _, shape := range []string{"chain", "list"} {
		files := map[string]string{}
		mods := "<module>app</module>"
		for i := 0; i < n; i++ {
			for v := 1; v <= 2; v++ {
				body := fmt.Sprintf("<groupId>h</groupId><artifactId>n%d</artifactId><version>%d</version><packaging>pom</packaging>", i, v)
				if shape == "chain" && i+1 < n {
					body += hManaged(r23Import(fmt.Sprintf("n%d", i+1), 1)) + alt(i+1)
				}
				files[fmt.Sprintf("l%dv%d/pom.xml", i, v)] = hPom(body)
				mods += fmt.Sprintf("<module>l%dv%d</module>", i, v)
			}
		}
		app := "<groupId>h</groupId><artifactId>app</artifactId><version>1</version>"
		if shape == "chain" {
			app += hManaged(r23Import("n0", 1)) + alt(0)
		} else {
			var imps, profs strings.Builder
			for i := 0; i < n; i++ {
				imps.WriteString(r23Import(fmt.Sprintf("n%d", i), 1))
				fmt.Fprintf(&profs, "<profile><id>j%d</id><activation><jdk>[11,)</jdk></activation>%s</profile>", i, hManaged(r23Import(fmt.Sprintf("n%d", i), 2)))
			}
			app += hManaged(imps.String()) + "<profiles>" + profs.String() + "</profiles>"
		}
		files["app/pom.xml"] = hPom(app, hDeps(r4dep("g", "m", "")))
		files["pom.xml"] = hPom("<groupId>h</groupId><artifactId>agg</artifactId><version>1</version><packaging>pom</packaging><modules>" + mods + "</modules>")
		root := writeTree(t, files)
		w := NewWalk(root, nil)
		w.Read(filepath.Join(root, "app", "pom.xml"), Options{})
		// Each import looked at once a way, two ways, for the one question.
		if steps, bound := w.pom.importSteps, 4*n*n; steps > bound {
			t.Errorf("%s of %d uncertain imports: %d import steps for one question; want at most %d", shape, n, steps, bound)
		}
	}
}

// r23NotFound is a repository that has no pom.
type r23NotFound struct{}

func (r23NotFound) RemotePom(string, string, string, []string) (*RemotePom, RemoteOutcome) {
	return nil, RemoteNotFound
}

// Review 23, L1: two ways that give one version, one of them past a pom
// whose content is not known (an uncertain import below the alternative
// BOM) and the other not, do not give it: the reasons a way came past are
// compared, not the version alone; and an uncertain import below an
// imported pom is not asked each way.
func TestWaysThatMeetDifferentReasonsDoNotAgree(t *testing.T) {
	bx2 := hPom("<groupId>t</groupId><artifactId>bx</artifactId><version>2</version><packaging>pom</packaging>",
		hManaged(r4import("t", "bn", "1")), hProfiles(hProfile("j", "<jdk>[17,)</jdk>", hManaged(r4import("t", "bn", "2")))))
	files := map[string]string{
		"pom.xml": hRoot("root", hModules("bx", "bx2", "bn", "by"), hManaged(r4import("t", "bx", "1"), r4import("t", "gone", "1"), r4import("t", "by", "1")),
			hDeps(r4dep("g", "m", "")), hProfiles(hProfile("j", "<jdk>[17,)</jdk>", hManaged(r4import("t", "bx", "2"))))),
		"bx/pom.xml":  hRoot("bx", hManaged(r4dep("g", "other", "1"))),
		"bx2/pom.xml": bx2,
		"bn/pom.xml":  hRoot("bn"),
		"by/pom.xml":  hRoot("by", hManaged(r4dep("g", "m", "1.0"))),
	}
	// Every repository answers that it has no t:gone:1: both ways pass it
	// with that reason, and only the alternative's way comes past a pom
	// whose content is not known.
	if got := r15Rows(t, files, "pom.xml", r23NotFound{}); got != "g:m=|"+model.VersionReasonProfileNotDetermined {
		t.Errorf("%s; want withheld: one way comes past a pom whose content is not known", got)
	}
}

// Review 24, F2 (the coordinator's decision): an uncertain import below an
// imported pom is asked each way too, once in a question: both ways give
// 2.0 (b03), and ways that differ are not known.
func TestAnUncertainImportBelowAnImportIsAskedEachWay(t *testing.T) {
	for _, c := range []struct{ two, want string }{
		{"2.0", "g:m=2.0|"},
		{"2.1", "g:m=|" + model.VersionReasonProfileNotDetermined},
	} {
		bn := func(v, m string) string {
			return hPom("<groupId>t</groupId><artifactId>bn</artifactId><version>"+v+"</version><packaging>pom</packaging>", hManaged(r4dep("g", "m", m)))
		}
		files := map[string]string{
			"pom.xml": hRoot("root", hModules("bx", "bn1", "bn2"), hManaged(r4import("t", "bx", "1")), hDeps(r4dep("g", "m", ""))),
			"bx/pom.xml": hRoot("bx", hManaged(r4import("t", "bn", "1")),
				hProfiles(hProfile("j", "<jdk>[17,)</jdk>", hManaged(r4import("t", "bn", "2"))))),
			"bn1/pom.xml": bn("1", "2.0"), "bn2/pom.xml": bn("2", c.two),
		}
		if got := r16Version(t, files, "pom.xml"); got != c.want {
			t.Errorf("bn:2 manages %s: %s; want %s", c.two, got, c.want)
		}
	}
}

// Review 23, M3: an entry of a nearer pom that only a profile whose state is
// not known holds, which would take the place of a parent's import, is
// asked each way: with it and without it the version is the same (i12).
func TestAMaybeShadowedImportIsAskedEachWay(t *testing.T) {
	for _, c := range []struct{ by, want string }{
		{"12.1", "g:m=12.1|"},
		{"12.2", "g:m=|" + model.VersionReasonProfileNotDetermined},
	} {
		files := map[string]string{
			"pom.xml":    hRoot("root", hModules("bx", "by", "app"), hManaged(r4import("t", "bx", "1"), r4import("t", "by", "1"))),
			"bx/pom.xml": hRoot("bx", hManaged(r4dep("g", "m", "12.1"))),
			"by/pom.xml": hRoot("by", hManaged(r4dep("g", "m", c.by))),
			"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", "")),
				hProfiles(hProfile("d", "<jdk>[17,)</jdk>", hManaged("<dependency><groupId>t</groupId><artifactId>bx</artifactId><version>1</version><type>pom</type></dependency>")))),
		}
		if got := r16Version(t, files, "app/pom.xml"); got != c.want {
			t.Errorf("by manages %s: %s; want %s", c.by, got, c.want)
		}
	}
}

// Review 23, M4 and M5: a pom roots build with different contexts is read
// with each root's build whole, and a row is the one every build gives:
// roots that agree through different profiles (p13, p14) or through an
// imported pom each reads its own way (b07) agree; roots that do not, do
// not (c06).
func TestRootsAreComparedByWhatTheyGive(t *testing.T) {
	two := func(a, b, m string, extra map[string]string) map[string]string {
		f := map[string]string{"a/pom.xml": hRoot("ra", hModules("../m")), "b/pom.xml": hRoot("rb", hModules("../m")), "m/pom.xml": m}
		if a != "" {
			f["a/.mvn/maven.config"] = a
		}
		if b != "" {
			f["b/.mvn/maven.config"] = b
		}
		for k, v := range extra {
			f[k] = v
		}
		return f
	}
	module := func(profiles ...string) string {
		return hPom(hID("m"), hProps("v", "13.0"), hDeps(r4dep("g", "m", "${v}")), hProfiles(profiles...))
	}
	bom := hRoot("bq", hManaged(r4dep("g", "q", "1")), hProfiles(hProfile("q", hProperty("x", "1"), hManaged(r4dep("g", "q", "2")))))
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"p13: e on in a, d by default in b", two("-Dx=1\n", "", module(
			hProfile("d", "<activeByDefault>true</activeByDefault>", hProps("v", "13.1")),
			hProfile("e", hProperty("x", "1"), hProps("v", "13.1"))), nil), "g:m=13.1|"},
		{"p14: -P d in a, -P e in b", two("-Pd\n", "-Pe\n", module(
			hProfile("d", "", hProps("v", "13.1")), hProfile("e", "", hProps("v", "13.1"))), nil), "g:m=13.1|"},
		{"c06: the roots differ", two("-Pd\n", "", module(hProfile("d", "", hProps("v", "13.1"))), nil), "g:m=|" + model.VersionReasonProfileNotDetermined},
		{"b07: an imported pom each root reads with x off", map[string]string{
			"a/.mvn/maven.config": "-Dx=2\n", "a/pom.xml": hRoot("ra", hModules("../m", "../bq")),
			"b/.mvn/maven.config": "-Dx=3\n", "b/pom.xml": hRoot("rb", hModules("../m", "../bq")),
			"bq/pom.xml": bom, "m/pom.xml": hPom(hID("m"), hManaged(r4import("t", "bq", "1")), hDeps(r4dep("g", "q", ""))),
		}, "g:q=1|"},
		{"b07, one root has x=1", map[string]string{
			"a/.mvn/maven.config": "-Dx=1\n", "a/pom.xml": hRoot("ra", hModules("../m", "../bq")),
			"b/.mvn/maven.config": "-Dx=3\n", "b/pom.xml": hRoot("rb", hModules("../m", "../bq")),
			"bq/pom.xml": bom, "m/pom.xml": hPom(hID("m"), hManaged(r4import("t", "bq", "1")), hDeps(r4dep("g", "q", ""))),
		}, "g:q=|" + model.VersionReasonProfileNotDetermined},
	} {
		if got := r16Version(t, c.files, "m/pom.xml"); got != c.want {
			t.Errorf("%s: %s; want %s", c.name, got, c.want)
		}
	}
}

// Review 23, H1: a backslash in jvm.config makes the build's command line
// the machine's shell's: withheld, and said so once; a refusal among the
// words before it is the refusal.
func TestABackslashInJVMConfigIsTheShells(t *testing.T) {
	pom := hRoot("root", hProps("lib.version", "1"), hDeps(r4dep("g", "m", "${lib.version}")))
	for jvm, said := range map[string]string{
		"-Dz=C:\\Users\\x -Dv=1\n": "depends on the machine's shell",
		"-jar x.jar -Dz=a\\b\n":    "is not a list of options",
	} {
		var log bytes.Buffer
		root := writeTree(t, map[string]string{"pom.xml": pom, ".mvn/jvm.config": jvm})
		w := NewWalk(root, slog.New(slog.NewTextHandler(&log, nil)))
		var rows []string
		for _, d := range w.Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
			rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
		}
		if got := strings.Join(rows, " "); got != "g:m=|"+model.VersionReasonValueNotRead {
			t.Errorf("%q: %s; want withheld", jvm, got)
		}
		if strings.Count(log.String(), said) != 1 {
			t.Errorf("%q: not said once that it %s:\n%s", jvm, said, log.String())
		}
	}
}
