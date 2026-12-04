// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Review 32, M-alpha and L-beta: a part the build does not give makes the
// duplicate question open only when another pom the root reaches has the
// same known parts. f05 (t at the top of the clone, listing q and mb) and
// f06: mb's version rests on a jdk profile and no other pom is t:b, so t
// is built and q/m, which q's .mvn would read differently, is t's (5.0).
// When mb is t:m as well, the question is open: withheld. And a version
// that a parent the chain does not find may set is not known: the same.
func TestAnUnknownCoordinateOpensOnlyWhatItCanMatch(t *testing.T) {
	mb := func(artifact string) string {
		return hPom("<groupId>t</groupId><artifactId>"+artifact+"</artifactId><version>${rv}</version>", hProps("v", "1.0", "rv", "1"),
			hProfiles(hProfile("j", "<jdk>[11,)</jdk>", hProps("rv", "2"))), hDeps(r4dep("g", artifact, "${v}")))
	}
	f05 := map[string]string{
		"pom.xml": hRoot("rt", hModules("q", "mb")), "q/.mvn/maven.config": "-Dv=5.2\n", "q/pom.xml": hRoot("q", hModules("m")),
		"q/m/pom.xml": r29Module("m", "5.0"), "mb/pom.xml": mb("b"),
	}
	f06 := func(artifact string) map[string]string {
		return map[string]string{
			"t/pom.xml": hRoot("rt", hModules("../q", "../mb")), "q/.mvn/maven.config": "-Dv=6.2\n", "q/pom.xml": hRoot("q", hModules("../m")),
			"m/pom.xml": r29Module("m", "6.0"), "mb/pom.xml": mb(artifact),
		}
	}
	gap := r30Pair("-Dv=1.9\n", hPom("<parent><groupId>gone</groupId><artifactId>gone</artifactId><version>1</version><relativePath/></parent><groupId>t</groupId><artifactId>m</artifactId><version>${rv}</version>", hProps("v", "1.0"), hDeps(r4dep("g", "m", "${v}"))))
	withheld := "g:m=|" + model.VersionReasonValueNotRead
	r29Check(t, []r29Case{
		{"f05", f05, "q/m/pom.xml", "g:m=5.0|"},
		{"f06", f06("b"), "m/pom.xml", "g:m=6.0|"},
		{"f06 with mb t:m", f06("m"), "m/pom.xml", withheld},
		{"a23", gap, "m1/pom.xml", withheld},
	})
}

// r32Chain is review 32's shape: tops t0..t(k-1), each with a .mvn of its
// own, list a0; a0 lists n poms whose parent is the last of a chain of d
// poms, each with f profiles (file activations when file, else property
// ones); the poms' versions are ${r} (set by the first of the chain) and
// their artifacts m0..m(n-1), or all m, with the versions ${r}.<i>, when
// same.
func r32Chain(k, n, d, f int, file, same bool) map[string]string {
	files := map[string]string{}
	for i := 0; i < d; i++ {
		var profiles strings.Builder
		for j := 0; j < f; j++ {
			activation := hProperty(fmt.Sprintf("y%d", j), "")
			if file {
				activation = fmt.Sprintf("<file><exists>${basedir}/y%d</exists></file>", j)
			}
			profiles.WriteString(hProfile(fmt.Sprintf("f%d", j), activation, hProps(fmt.Sprintf("r%d", j), "1")))
		}
		parent, props := "", ""
		if i > 0 {
			parent = fmt.Sprintf("<parent><groupId>h</groupId><artifactId>c%d</artifactId><version>1</version><relativePath>../c%d</relativePath></parent>", i-1, i-1)
		} else {
			props = hProps("r", "1", "v", "1.0")
		}
		files[fmt.Sprintf("c%d/pom.xml", i)] = hPom(parent, fmt.Sprintf("<groupId>h</groupId><artifactId>c%d</artifactId><version>1</version><packaging>pom</packaging>", i), props, hProfiles(profiles.String()))
	}
	var mods []string
	for i := 0; i < n; i++ {
		artifact, version := fmt.Sprintf("m%d", i), "${r}"
		if same {
			artifact, version = "m", fmt.Sprintf("${r}.%d", i)
		}
		deps := ""
		if i == 0 {
			deps = hDeps(r4dep("g", "m", "${v}"))
		}
		files[fmt.Sprintf("a0/%d/pom.xml", i)] = hPom(fmt.Sprintf("<parent><groupId>h</groupId><artifactId>c%d</artifactId><version>1</version><relativePath>../../c%d</relativePath></parent>", d-1, d-1),
			"<artifactId>"+artifact+"</artifactId><version>"+version+"</version>", deps)
		mods = append(mods, fmt.Sprint(i))
	}
	files["a0/pom.xml"] = hRoot("a0", hModules(mods...))
	for i := 0; i < k; i++ {
		files[fmt.Sprintf("t%d/pom.xml", i)] = hRoot(fmt.Sprintf("x%d", i), hModules("../a0"))
		files[fmt.Sprintf("t%d/.mvn/maven.config", i)] = fmt.Sprintf("-Dz%d\n", i)
	}
	return files
}

// Review 32, H-alpha: the coordinates worked out in a context cost what
// the comparison needs. On review 32's shapes (512 tops, 256 poms of
// ${r} versions under a chain of 31 poms with 16 file profiles each, or 64
// property profiles) no two poms can be one project, so none is worked
// out; when they all are t:m (versions ${r}.<i>), each chain pom has its
// profiles decided once for each context, and what that work may reach is
// bounded by mvnRootEntries.
func TestCoordinatesInAContextCostWhatTheComparisonNeeds(t *testing.T) {
	const d = pomChainLimit - 1
	for _, c := range []struct {
		name       string
		k, n, f    int
		file, same bool
	}{
		{"file profiles", 512, 256, 16, true, false},
		{"property profiles", 512, 256, 64, false, false},
		{"one artifact, property profiles", 64, 64, 64, false, true},
		{"one artifact, file profiles", 64, 64, 16, true, true},
	} {
		root := writeTree(t, r32Chain(c.k, c.n, d, c.f, c.file, c.same))
		start := time.Now()
		w := NewWalk(root, nil)
		w.pom.indexTree()
		// What indexing the tree decides is not the comparison's.
		indexing := w.pom.profileDecisions
		w.pom.indexRoots()
		took := time.Since(start)
		decided := w.pom.profileDecisions - indexing
		switch {
		case c.same && decided == 0:
			// Review 35, L1: these shapes must decide profiles; a count
			// that stays at nothing counts nothing.
			t.Errorf("%s: no profile decided; the comparison must decide the chains", c.name)
		case !c.same && w.pom.coordsWorked != 0:
			t.Errorf("%s: %d coordinates worked out in a context; want none (no two poms can be one project)", c.name, w.pom.coordsWorked)
		case c.same && !c.file && decided > c.k*d*c.f:
			// profileDecisions counts every decision, cached or not
			// (review 33, F2: layerWork counts only the cache's).
			t.Errorf("%s: %d profiles decided; want at most %d (each chain pom once a context)", c.name, decided, c.k*d*c.f)
		case c.same && decided > mvnRootEntries+d*c.f:
			t.Errorf("%s: %d profiles decided; want at most %d", c.name, decided, mvnRootEntries+d*c.f)
		}
		t.Logf("%s: indexRoots %v, %d coordinates worked out, %d profiles decided", c.name, took, w.pom.coordsWorked, decided)
		if !c.same || !c.file {
			var rows []string
			for _, dep := range w.Read(filepath.Join(root, "a0", "0", "pom.xml"), Options{}).Deps {
				rows = append(rows, dep.Name+"="+dep.Version+"|"+dep.VersionReason)
			}
			if len(rows) != 1 || rows[0] != "g:m=1.0|" {
				t.Errorf("%s: a0/0 %v; want 1.0", c.name, rows)
			}
		}
	}
}

// Review 32, L-alpha: the coordinates worked out in a context are kept up
// to mvnRootEntries pairs of a pom and a context: tops in their own
// contexts reaching poms that are all t:m with ${r} versions, more pairs
// than that, and chains with no profiles (nothing else bounds it).
func TestTheCoordinatesKeptInAContextAreBounded(t *testing.T) {
	k := pomChainLimit * pomChainLimit
	n := mvnRootEntries/k + 1
	root := writeTree(t, r32Chain(k, n, 1, 0, false, true))
	w := NewWalk(root, nil)
	w.pom.indexRoots()
	if w.pom.coordsWorked > mvnRootEntries {
		t.Errorf("%d tops reaching %d poms: %d coordinates worked out in a context; want at most %d", k, n, w.pom.coordsWorked, mvnRootEntries)
	}
}
