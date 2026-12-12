// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// r19Read reads the poms of files in the order given, in one walk, and
// gives each one's rows.
func r19Read(t *testing.T, files map[string]string, order ...string) map[string]string {
	t.Helper()
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	out := map[string]string{}
	for _, rel := range order {
		var rows []string
		for _, d := range w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{}).Deps {
			if !d.ManagedEntry {
				rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
			}
		}
		out[rel] = strings.Join(rows, " ")
	}
	return out
}

// Review 19, H-1: a context whose jvm.config names an options file by a
// path of the start directory, or whose maven.config names a toolchains
// file, is the start directory's, not every directory's below its .mvn:
// whatever order the poms are read in (cases c01, c02, c09 to c14; Maven
// 3.10.0's answers).
func TestAContextThatNamesAFileOfTheStartDirectoryIsNotShared(t *testing.T) {
	v := func(a string, parent bool) string {
		if parent {
			return hChild("root", "", a, hDeps(r4dep("g", "m", "${v}")))
		}
		return hPom(hID(a), hDeps(r4dep("g", "m", "${v}")))
	}
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	for _, c := range []struct {
		name  string
		files map[string]string
		want  map[string]string
	}{
		{"c01: standalone builds, each its own options file", map[string]string{
			".mvn/jvm.config": "-XX:VMOptionsFile=o\n", "o": "-Dv=0.5\n", "x/o": "-Dv=1.1\n", "y/o": "-Dv=1.2\n",
			"x/pom.xml": v("x", false), "y/pom.xml": v("y", false),
		}, map[string]string{"x/pom.xml": "g:m=1.1|", "y/pom.xml": "g:m=1.2|"}},
		{"c09: a root build and a standalone one", map[string]string{
			".mvn/jvm.config": "-XX:VMOptionsFile=o\n", "o": "-Dv=9.0\n", "x/o": "-Dv=9.1\n",
			"pom.xml": hRoot("root", hDeps(r4dep("g", "m", "${v}"))), "x/pom.xml": v("x", false),
		}, map[string]string{"pom.xml": "g:m=9.0|", "x/pom.xml": "g:m=9.1|"}},
		{"c10: a reactor, an options file at the root and in a module", map[string]string{
			".mvn/jvm.config": "-XX:VMOptionsFile=o\n", "o": "-Dv=10.0\n", "app/o": "-Dv=10.1\n",
			"pom.xml": hRoot("root", hModules("app"), hDeps(r4dep("g", "m", "${v}"))), "app/pom.xml": v("app", true),
		}, map[string]string{"pom.xml": "g:m=10.0|", "app/pom.xml": "g:m=10.0|"}},
		{"c11: the natural .mvn/jvm.options", map[string]string{
			".mvn/jvm.config": "-XX:VMOptionsFile=.mvn/jvm.options\n", ".mvn/jvm.options": "-Dv=11.0\n",
			"pom.xml": hRoot("root", hModules("app"), hDeps(r4dep("g", "m", "${v}"))), "app/pom.xml": v("app", true),
		}, map[string]string{"pom.xml": "g:m=11.0|", "app/pom.xml": "g:m=11.0|"}},
		{"c12: modules a and b, one with its own options file", map[string]string{
			".mvn/jvm.config": "-XX:VMOptionsFile=jvm.options\n", ".mvn/maven.config": "-Dw=12.5\n",
			"jvm.options": "-Dv=12.0\n", "a/jvm.options": "-Dv=12.1\n",
			"pom.xml": hRoot("root", hModules("a", "b")), "a/pom.xml": v("a", true), "b/pom.xml": v("b", true),
		}, map[string]string{"a/pom.xml": "g:m=12.0|", "b/pom.xml": "g:m=12.0|"}},
		{"c13: the module first in byte order holds an options file", map[string]string{
			".mvn/jvm.config": "-XX:VMOptionsFile=opts/o\n", "opts/o": "-Dv=13.0\n", "aa/opts/o": "-Dv=13.1\n",
			"pom.xml": hRoot("root", hModules("zz", "aa"), hDeps(r4dep("g", "m", "${v}"))), "aa/pom.xml": v("aa", true), "zz/pom.xml": v("zz", true),
		}, map[string]string{"pom.xml": "g:m=13.0|", "aa/pom.xml": "g:m=13.0|", "zz/pom.xml": "g:m=13.0|"}},
		{"c14: a toolchains file only in a module (Maven refuses)", map[string]string{
			".mvn/maven.config": "-t\ntc.xml\n-Dv=14.0\n", "app/tc.xml": "<toolchains/>\n",
			"pom.xml": hRoot("root", hModules("app"), hDeps(r4dep("g", "m", "${v}"))), "app/pom.xml": v("app", true),
		}, map[string]string{"pom.xml": notRead, "app/pom.xml": notRead}},
	} {
		var poms []string
		for rel := range c.want {
			poms = append(poms, rel)
		}
		// Each pom first, then the rest: the module directories are read
		// in walk order, often before the root's.
		for _, first := range poms {
			order := []string{first}
			for _, rel := range poms {
				if rel != first {
					order = append(order, rel)
				}
			}
			got := r19Read(t, c.files, order...)
			for rel, want := range c.want {
				if got[rel] != want {
					t.Errorf("%s, read in the order %v: %s is %s; want %s", c.name, order, rel, got[rel], want)
				}
			}
		}
	}
}

// Review 19, M-1: an options file larger than a build file is not read
// (256 MB was), and is not modelled: the JVM's properties are not known.
func TestAnOptionsFileLargerThanABuildFileIsNotRead(t *testing.T) {
	files := map[string]string{"pom.xml": r16Profiled(hProperty("x", "")), ".mvn/jvm.config": "-XX:VMOptionsFile=.mvn/vm.opts\n"}
	root := writeTree(t, files)
	big := "-Dx=1 " + strings.Repeat(" ", int(MaxBuildFileBytes))
	if err := os.WriteFile(filepath.Join(root, ".mvn", "vm.opts"), []byte(big), 0o644); err != nil {
		t.Fatal(err)
	}
	var rows []string
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
	}
	if got := strings.Join(rows, " "); got != "g:m=|"+model.VersionReasonProfileNotDetermined {
		t.Errorf("an options file over the bound: %s; want the JVM's properties not known", got)
	}
}

// Review 19, M-2: profiles that put an import in the place of one of the
// pom's, decided in many module directories, lay it over the pom's imports:
// the pom's are never filed again per outcome, and every module gets the
// version its outcome gives.
func TestProfileImportsAreLaidOverThePomsImports(t *testing.T) {
	const imports, flags = 40, 3
	var managed, profiles strings.Builder
	for i := 0; i < imports; i++ {
		managed.WriteString(r4import("t", fmt.Sprintf("bom%d", i), "1"))
	}
	for i := 0; i < flags; i++ {
		fmt.Fprintf(&profiles, "<profile><id>p%d</id><activation><file><exists>k%d</exists></file></activation>%s</profile>", i, i,
			hManaged(r4import("t", fmt.Sprintf("bom%d", i), "2")))
	}
	mods := ""
	for j := 0; j < 1<<flags; j++ {
		mods += fmt.Sprintf("<module>d%d</module>", j)
	}
	for i := 0; i < imports; i++ {
		mods += fmt.Sprintf("<module>bom%d-1</module><module>bom%d-2</module>", i, i)
	}
	files := map[string]string{"pom.xml": hRoot("root", "<modules>"+mods+"</modules>", hManaged(managed.String()), "<profiles>"+profiles.String()+"</profiles>")}
	for i := 0; i < imports; i++ {
		for _, ver := range []string{"1", "2"} {
			files[fmt.Sprintf("bom%d-%s/pom.xml", i, ver)] = hPom(fmt.Sprintf("<groupId>t</groupId><artifactId>bom%d</artifactId><version>%s</version><packaging>pom</packaging>", i, ver),
				hManaged(r4dep("g", fmt.Sprintf("a%d", i), ver+".0")))
		}
	}
	for j := 0; j < 1<<flags; j++ {
		var ds []string
		for i := 0; i < flags+1; i++ {
			ds = append(ds, r4dep("g", fmt.Sprintf("a%d", i), ""))
			if i < flags && j&(1<<i) != 0 {
				files[fmt.Sprintf("d%d/k%d", j, i)] = ""
			}
		}
		files[fmt.Sprintf("d%d/pom.xml", j)] = hChild("root", "", fmt.Sprintf("m%d", j), hDeps(ds...))
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	for j := 0; j < 1<<flags; j++ {
		var want, got []string
		for i := 0; i < flags+1; i++ {
			v := "1.0"
			if i < flags && j&(1<<i) != 0 {
				v = "2.0"
			}
			want = append(want, fmt.Sprintf("g:a%d=%s", i, v))
		}
		for _, d := range w.Read(filepath.Join(root, fmt.Sprintf("d%d", j), "pom.xml"), Options{}).Deps {
			got = append(got, d.Name+"="+d.Version)
		}
		if strings.Join(got, " ") != strings.Join(want, " ") {
			t.Errorf("module %d:\n got %v\nwant %v", j, got, want)
		}
	}
	parent := w.pom.model(filepath.Join(root, "pom.xml"))
	base := parent.index().pomImports
	views := 0
	for _, in := range parent.injected {
		if in.mv == nil {
			continue
		}
		views++
		im := in.index().pomImports
		if im != base && (im.base != base || len(im.imports) != 0 || len(im.dead) != 0 || len(im.over) > flags) {
			t.Errorf("a view filed the pom's imports again: %d imports, %d dead marks, %d laid over", len(im.imports), len(im.dead), len(im.over))
		}
	}
	if views < 1<<flags-1 {
		t.Errorf("%d views; the premise is one per outcome that puts an import in", views)
	}
}
