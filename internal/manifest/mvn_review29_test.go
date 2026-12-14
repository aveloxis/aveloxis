// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// r29Module is the pom m of the review 29 cases: its dependency's version
// is ${v}, which its own properties set to v.
func r29Module(artifact, v string) string {
	return hPom(hID(artifact), hProps("v", v), hDeps(r4dep("g", "m", "${v}")))
}

// r29Case is one tree of review 29 and what the reader must answer for one
// of its poms, read alone and after the others.
type r29Case struct {
	name  string
	files map[string]string
	pom   string
	want  string
}

// r29Check reads each case's pom alone and after every other pom, in the
// tree as written and with its directories renamed so that they sort the
// other way round (review 30: what the reader answers must not depend on
// the names of the directories).
func r29Check(t *testing.T, cases []r29Case) {
	t.Helper()
	for _, c := range cases {
		files, pom := r29Renamed(c.files, c.pom)
		for _, tree := range []struct {
			name  string
			files map[string]string
			pom   string
		}{{"as written", c.files, c.pom}, {"renamed", files, pom}} {
			var all []string
			for rel := range tree.files {
				if strings.HasSuffix(rel, ".xml") && rel != tree.pom {
					all = append(all, rel)
				}
			}
			sort.Strings(all)
			for _, order := range [][]string{{tree.pom}, append(all, tree.pom)} {
				if got := r19Read(t, tree.files, order...)[tree.pom]; got != c.want {
					t.Errorf("%s (%s), %s read after %d poms: %s; want %s", c.name, tree.name, tree.pom, len(order)-1, got, c.want)
				}
			}
		}
	}
}

// r29Renamed is the tree with each directory at its top renamed, the
// first in byte order to the last name and so on, and the module entries
// and relative paths that name them rewritten (../x from a directory, and
// x, ./x and x/pom.xml from a pom at the top of the clone: review 32,
// I-alpha); and the path of pom in it.
func r29Renamed(files map[string]string, pom string) (map[string]string, string) {
	var tops []string
	seen := map[string]bool{}
	for rel := range files {
		if top, _, found := strings.Cut(rel, "/"); found && !seen[top] && !strings.HasPrefix(top, ".") {
			seen[top] = true
			tops = append(tops, top)
		}
	}
	sort.Strings(tops)
	name := map[string]string{}
	var pairs []string
	for i, top := range tops {
		name[top] = fmt.Sprintf("n%03d", len(tops)-1-i)
		pairs = append(pairs, "../"+top+"<", "../"+name[top]+"<", "../"+top+"/", "../"+name[top]+"/")
	}
	rewrite := strings.NewReplacer(pairs...)
	var atTop []string
	for _, top := range tops {
		for _, element := range []string{"module", "relativePath"} {
			for _, prefix := range []string{"", "./"} {
				open := "<" + element + ">" + prefix
				atTop = append(atTop, open+top+"<", open+name[top]+"<", open+top+"/", open+name[top]+"/")
			}
		}
	}
	rewriteTop := strings.NewReplacer(atTop...)
	path := func(rel string) string {
		top, rest, found := strings.Cut(rel, "/")
		if !found || name[top] == "" {
			return rel
		}
		return name[top] + "/" + rest
	}
	out := map[string]string{}
	for rel, body := range files {
		if path(rel) != rel {
			out[path(rel)] = rewrite.Replace(body)
		} else {
			out[rel] = rewriteTop.Replace(body)
		}
	}
	return out, path(pom)
}

// Review 29, F-2: a pom no root builds for sure is walked as a root in its
// own context, an aggregator before the poms it lists: v01 (a, which b
// lists only in its own context, builds m with its own -Dv), v03 and v06
// (t is listed only by a, in its own context, so there is no top: t is
// walked, a refused as a cycle), and v05 (a and s both build m and
// disagree: withheld).
func TestAPomNoRootBuildsIsWalkedAsARoot(t *testing.T) {
	byDefault := func(artifact, module string) string {
		return hRoot(artifact, hProfiles(hProfile("q", "<activeByDefault>true</activeByDefault>", hModules(module))))
	}
	v01 := map[string]string{
		"t/.mvn/maven.config": "-P\n!q\n", "t/pom.xml": hRoot("rt", hModules("../b")), "b/pom.xml": byDefault("b", "../a"),
		"a/.mvn/maven.config": "-Dv=1.1\n", "a/pom.xml": hRoot("a", hModules("../m")), "m/pom.xml": r29Module("m", "1.0"),
	}
	v05 := map[string]string{"s/.mvn/maven.config": "-Dv=5.2\n", "s/pom.xml": hRoot("rs", hModules("../m"))}
	for rel, body := range v01 {
		v05[rel] = body
	}
	v05["a/.mvn/maven.config"] = "-Dv=5.1\n"
	r29Check(t, []r29Case{
		{"v01", v01, "m/pom.xml", "g:m=1.1|"},
		{"v03", map[string]string{
			"t/.mvn/maven.config": "-Dx\n-Dv=3.1\n", "t/pom.xml": hRoot("rt", hModules("../a", "../m")),
			"a/pom.xml": hRoot("a", hProfiles(hProfile("q", hProperty("!x", ""), hModules("../t")))), "m/pom.xml": r29Module("m", "3.0"),
		}, "m/pom.xml", "g:m=3.1|"},
		{"v06", map[string]string{
			"t/.mvn/maven.config": "-P\n!q\n-Dv=6.1\n", "t/pom.xml": hRoot("rt", hModules("../a", "../b")), "a/pom.xml": byDefault("a", "../t"),
			"b/pom.xml": hRoot("b", hModules("../m")), "m/pom.xml": r29Module("m", "6.0"),
		}, "m/pom.xml", "g:m=6.1|"},
		{"v05", v05, "m/pom.xml", "g:m=|" + model.VersionReasonValueNotRead},
	})
}

// Review 29, F-3: a pom that one root reaches twice for sure, by the same
// file or by its coordinates, is in the reactor twice and Maven refuses the
// build ("is duplicated in the reactor"): the root gives no answer, and m
// is built started at the poms that list it (x01, x03 to x05). A module
// string that an on profile lists again is merged, not listed twice (x06).
func TestAPomInTheReactorTwiceRefusesTheRoot(t *testing.T) {
	top := func(v string, modules ...string) map[string]string {
		return map[string]string{"t/.mvn/maven.config": "-Dv=" + v + "\n", "t/pom.xml": hRoot("rt", hModules(modules...))}
	}
	x01 := hWith(top("1.1", "../x", "../y"), "x/pom.xml", hRoot("x", hModules("../m")), "y/pom.xml", hRoot("y", hModules("../m")), "m/pom.xml", r29Module("m", "1.0"))
	x03 := hWith(top("3.1", "../m1", "../m2"), "m1/pom.xml", r29Module("m", "3.0"), "m2/pom.xml", r29Module("m", "3.0"))
	x04 := hWith(top("4.1", "../m", "../m/pom.xml"), "m/pom.xml", r29Module("m", "4.0"))
	x05 := hWith(top("5.1", "../a", "../m"), "a/pom.xml", hRoot("a", hModules("../m")), "m/pom.xml", r29Module("m", "5.0"))
	x06 := map[string]string{
		"t/.mvn/maven.config": "-Pq\n-Dv=6.1\n", "t/pom.xml": hRoot("rt", hModules("../m"), hProfiles(hProfile("q", "", hModules("../m")))),
		"m/pom.xml": r29Module("m", "6.0"),
	}
	r29Check(t, []r29Case{
		{"x01", x01, "m/pom.xml", "g:m=1.0|"},
		{"x03", x03, "m1/pom.xml", "g:m=3.0|"},
		{"x04", x04, "m/pom.xml", "g:m=4.0|"},
		{"x05", x05, "m/pom.xml", "g:m=5.0|"},
		{"x06", x06, "m/pom.xml", "g:m=6.1|"},
	})
}

// Review 29, F-4: the sure reach of a root does not depend on the order
// the modules are listed in: m, which x lists through a profile whose state
// is not known and y lists plainly, is t's for sure whether x comes first
// (d01) or y (d02); and a sure cycle met first through that profile is a
// sure cycle, so t is refused and m is built started at itself (d08).
func TestASureReachDoesNotDependOnTheOrderModulesAreListed(t *testing.T) {
	jdk := "<jdk>[1,9)</jdk>"
	diamond := func(v string, first, second string) map[string]string {
		return map[string]string{
			"t/.mvn/maven.config": "-Dv=" + v + "\n", "t/pom.xml": hRoot("rt", hModules(first, second)),
			"x/pom.xml": hRoot("x", hProfiles(hProfile("j", jdk, hModules("../m")))), "y/pom.xml": hRoot("y", hModules("../m")),
			"m/pom.xml": r29Module("m", "1.0"),
		}
	}
	d08 := map[string]string{
		"t/.mvn/maven.config": "-Dv=8.1\n", "t/pom.xml": hRoot("rt", hModules("../x", "../z", "../m")),
		"x/pom.xml": hRoot("x", hProfiles(hProfile("j", jdk, hModules("../z")))),
		"z/pom.xml": hRoot("z", hModules("../w")), "w/pom.xml": hRoot("w", hModules("../z")), "m/pom.xml": r29Module("m", "8.0"),
	}
	r29Check(t, []r29Case{
		{"d01", diamond("1.1", "../x", "../y"), "m/pom.xml", "g:m=1.1|"},
		{"d02", diamond("2.1", "../y", "../x"), "m/pom.xml", "g:m=2.1|"},
		{"d08", d08, "m/pom.xml", "g:m=8.0|"},
	})
}

// Review 29, F-1: the modules indexRoots keeps are each pom's plain
// modules once, whatever the contexts it is reached in, and what profiles
// add up to mvnRootEntries: tops in contexts that each switch a different
// set of a's profiles on, the profiles listing nothing, and a with many
// plain modules (under 1 MB of poms) keep no copy of a's modules a context.
func TestTheModulesTheRootIndexKeepsAreBounded(t *testing.T) {
	const profiles = pomChainLimit / 4
	tops, n := 1<<profiles, pomChainLimit*pomChainLimit*2
	files := map[string]string{}
	var mods, profs strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&mods, "<module>%d</module>", i)
		files[fmt.Sprintf("a/%d/pom.xml", i)] = fmt.Sprintf("<project><artifactId>m%d</artifactId></project>", i)
	}
	files["a/0/pom.xml"] = r29Module("m0", "1.0")
	for b := 0; b < profiles; b++ {
		profs.WriteString(hProfile(fmt.Sprintf("q%d", b), hProperty(fmt.Sprintf("y%d", b), "")))
	}
	files["a/pom.xml"] = hRoot("a", "<modules>"+mods.String()+"</modules>", hProfiles(profs.String()))
	for i := 0; i < tops; i++ {
		files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("t%d", i), hModules("../a"))
		config := "-Dz\n"
		for b := 0; b < profiles; b++ {
			if i>>b&1 == 1 {
				config += fmt.Sprintf("-Dy%d\n", b)
			}
		}
		files[fmt.Sprintf("t%d/.mvn/maven.config", i)] = config
	}
	size := 0
	for _, body := range files {
		size += len(body)
	}
	if size >= 1<<20 {
		t.Fatalf("the tree is %d bytes; the case is one under 1 MB", size)
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	w.pom.indexRoots()
	if w.pom.rootModules > n+tops {
		t.Errorf("%d tops in %d contexts reaching a's %d modules: %d module entries kept; want at most %d (each plain module once)", tops, len(w.pom.rootCtx), n, w.pom.rootModules, n+tops)
	}
	var rows []string
	for _, d := range w.Read(filepath.Join(root, "a", "0", "pom.xml"), Options{}).Deps {
		rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
	}
	if len(rows) != 1 || rows[0] != "g:m=1.0|" {
		t.Errorf("a/0: %v; want 1.0 (every top agrees)", rows)
	}
}
