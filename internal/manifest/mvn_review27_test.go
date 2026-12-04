// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Review 27, H-1: a pom no top builds, for sure or maybe, is its own root,
// read in its own directory's context: m, which a's profile lists, where
// every top switches the profile off (r01, r22), asks it differently from
// its own .mvn (r16, r23) or turns it off by a property (r25).
func TestAPomNoTopBuildsIsItsOwnRoot(t *testing.T) {
	byDefault := hRoot("agg", hProfiles(hProfile("q", "<activeByDefault>true</activeByDefault>", hModules("../m"))))
	module := func(v string) string { return hPom(hID("m"), hProps("v", v), hDeps(r4dep("g", "m", "${v}"))) }
	for _, c := range []struct {
		name  string
		files map[string]string
		want  string
	}{
		{"r01", map[string]string{"t/.mvn/maven.config": "-P\n!q\n-Dv=1.1\n", "t/pom.xml": hRoot("rt", hModules("../a")), "a/pom.xml": byDefault, "m/pom.xml": module("1.0")}, "g:m=1.0|"},
		{"r22", map[string]string{"t1/.mvn/maven.config": "-P\n!q\n-Dv=22.1\n", "t1/pom.xml": hRoot("r1", hModules("../a")),
			"t2/.mvn/maven.config": "-P\n!q\n-Dv=22.2\n", "t2/pom.xml": hRoot("r2", hModules("../a")), "a/pom.xml": byDefault, "m/pom.xml": module("22.0")}, "g:m=22.0|"},
		{"r16", map[string]string{"t/.mvn/maven.config": "-P\n!q\n-Dv=16.1\n", "t/pom.xml": hRoot("rt", hModules("../a")), "a/.mvn/maven.config": "-Dv=16.2\n", "a/pom.xml": byDefault, "m/pom.xml": module("16.0")}, "g:m=16.0|"},
		{"r23", map[string]string{"t/.mvn/maven.config": "-Dv=23.1\n", "t/pom.xml": hRoot("rt", hModules("../a")), "a/.mvn/maven.config": "-Pq\n",
			"a/pom.xml": hRoot("agg", hProfiles(hProfile("q", "", hModules("../m")))), "m/pom.xml": module("23.0")}, "g:m=23.0|"},
		{"r25", map[string]string{"t/.mvn/maven.config": "-Dx\n-Dv=25.1\n", "t/pom.xml": hRoot("rt", hModules("../a")),
			"a/pom.xml": hRoot("agg", hProfiles(hProfile("q", hProperty("!x", ""), hModules("../m")))), "m/pom.xml": module("25.0")}, "g:m=25.0|"},
	} {
		for _, order := range [][]string{{"m/pom.xml"}, {"a/pom.xml", "m/pom.xml"}} {
			if got := r19Read(t, c.files, order...)["m/pom.xml"]; got != c.want {
				t.Errorf("%s, read in the order %v: %s; want %s", c.name, order, got, c.want)
			}
		}
	}
}

// Review 27, M-1: a top whose reach holds an aggregation cycle is a build
// Maven refuses: it gives no answer, and the others decide (r11: Maven
// started at a refuses, started at b gives 11.0).
func TestATopWithAnAggregationCycleGivesNoAnswer(t *testing.T) {
	files := map[string]string{
		"a/.mvn/maven.config": "-Pq\n-Dv=11.1\n", "a/pom.xml": hRoot("ra", hModules("../b")),
		"b/pom.xml": hRoot("rb", hModules("../m"), hProfiles(hProfile("q", "", hModules("../a")))),
		"m/pom.xml": hPom(hID("m"), hProps("v", "11.0"), hDeps(r4dep("g", "m", "${v}"))),
	}
	if got := r16Version(t, files, "m/pom.xml"); got != "g:m=11.0|" {
		t.Errorf("%s; want 11.0", got)
	}
}

// Review 27, L-1: roots whose -D values refer to a name they give
// differently are read each with its own value (k02 of review 26: Maven 2.1
// from a, 2.2 from b): withheld, not one of them.
func TestRootsThatResolveADefineDifferentlyAreWithheld(t *testing.T) {
	files := map[string]string{
		"a/.mvn/jvm.config": "-Dv=${w}\n", "a/.mvn/maven.config": "-Dw=2.1\n", "a/pom.xml": hRoot("ra", hModules("../m")),
		"b/.mvn/jvm.config": "-Dv=${w}\n", "b/.mvn/maven.config": "-Dw=2.2\n", "b/pom.xml": hRoot("rb", hModules("../m")),
		"m/pom.xml": hPom(hID("m"), hDeps(r4dep("g", "m", "${v}"))),
	}
	for _, order := range [][]string{{"m/pom.xml"}, {"a/pom.xml", "b/pom.xml", "m/pom.xml"}} {
		if got := r19Read(t, files, order...)["m/pom.xml"]; got != "g:m=|"+model.VersionReasonValueNotRead {
			t.Errorf("read in the order %v: %s; want withheld", order, got)
		}
	}
}

// Review 27, H-2 and L-2: what indexRoots keeps is bounded, for one pom
// (mvnRootContexts) and for the walk (mvnRootEntries), and a pom past either
// has what rests on its command line withheld.
func TestWhatTheRootIndexKeepsIsBounded(t *testing.T) {
	if mvnRootContexts != pomChainLimit*pomChainLimit || mvnRootEntries != mvnRootContexts*pomChainLimit*pomChainLimit {
		t.Fatalf("the bounds are %d and %d", mvnRootContexts, mvnRootEntries)
	}
	notRead := "g:m=|" + model.VersionReasonValueNotRead
	// One pom reached in one context more than mvnRootContexts.
	files := map[string]string{"m/pom.xml": hPom(hID("m"), hProps("v", "1"), hDeps(r4dep("g", "m", "${v}")))}
	for i := 0; i <= mvnRootContexts; i++ {
		files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("t%d", i), hModules("../m"))
		files[fmt.Sprintf("t%d/.mvn/maven.config", i)] = fmt.Sprintf("-Dx=%d\n", i)
	}
	if got := r16Version(t, files, "m/pom.xml"); got != notRead {
		t.Errorf("a pom in %d contexts: %s; want its command line withheld", mvnRootContexts+1, got)
	}
	// The walk: tops in their own contexts each reaching many poms, more
	// pairs together than mvnRootEntries: the first half of the tops fill
	// it, so every pom the second half reaches, m0 among them, is past it
	// (review 29, F-6).
	const tops = pomChainLimit * 8
	n := mvnRootEntries/(tops/2) + 1
	files = map[string]string{}
	mods := ""
	for i := 0; i < n; i++ {
		files[fmt.Sprintf("m%d/pom.xml", i)] = fmt.Sprintf("<project><groupId>t</groupId><artifactId>m%d</artifactId><version>1</version></project>", i)
		mods += fmt.Sprintf("<module>../m%d</module>", i)
	}
	files["m0/pom.xml"] = hPom(hID("m0"), hProps("v", "1"), hDeps(r4dep("g", "m", "${v}")))
	files["a/pom.xml"] = "<project><groupId>t</groupId><artifactId>a</artifactId><version>1</version><packaging>pom</packaging><modules>" + mods + "</modules></project>"
	for i := 0; i < tops; i++ {
		files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("t%d", i), hModules("../a"))
		files[fmt.Sprintf("t%d/.mvn/maven.config", i)] = fmt.Sprintf("-Dx=%d\n", i)
	}
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	w.pom.indexRoots()
	if !w.pom.rootsPast[filepath.Join(root, "m0", "pom.xml")] {
		t.Errorf("%d tops reaching %d poms: m0 is not past the walk's bound", tops, n)
	}
	var rows []string
	for _, d := range w.Read(filepath.Join(root, "m0", "pom.xml"), Options{}).Deps {
		rows = append(rows, d.Name+"="+d.Version+"|"+d.VersionReason)
	}
	if len(rows) != 1 || rows[0] != notRead {
		t.Errorf("m0, past the bound: %v; want withheld", rows)
	}
}
