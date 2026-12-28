// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"unsafe"

	"github.com/aveloxis/aveloxis/internal/model"
)

// keptWalk reads the poms of a tree of files as the collector's walk does
// and settles them, on a walk asked to keep its Maven trees of at least
// minPoms poms within limit (limit < 0: not asked). It returns the walk,
// still open, and the settling's own result.
func keptWalk(t *testing.T, files map[string]string, limit, minPoms int) (*Walk, MavenManaged) {
	t.Helper()
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	t.Cleanup(w.Close)
	if limit >= 0 {
		w.KeepMavenTrees(limit, minPoms)
	}
	var all []model.LibyearDep
	_ = filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return nil
		}
		if info.IsDir() {
			if filepath.Base(path) == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, _ := filepath.Rel(root, path)
		d := w.Read(path, Options{})
		for i := range d.Deps {
			d.Deps[i].ManifestPath = filepath.ToSlash(rel)
		}
		all = append(all, d.Deps...)
		return nil
	})
	if before := w.MavenTrees(); before.Settled || before.Over || len(before.Trees) != 0 {
		t.Errorf("before the settling the walk hands out %+v; want nothing, and not settled", before)
	}
	return w, w.SettleMavenManaged(all)
}

// keptTrees is keptWalk for a caller that wants what was kept.
func keptTrees(t *testing.T, files map[string]string, limit, minPoms int) (MavenTreesKept, MavenManaged) {
	t.Helper()
	w, res := keptWalk(t, files, limit, minPoms)
	return w.MavenTrees(), res
}

// keptTreesFixture is a clone with: a build of a root and three modules,
// one of them named by its file; a build whose module is not there (not read
// whole); a pom on its own; a pom that is no XML; a pom under vendor, which
// the tree index does not enter; and a manifest that is not Maven's.
func keptTreesFixture() map[string]string {
	dep := `<dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies>`
	return map[string]string{
		"pom.xml":                  `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging><modules><module>app</module><module>lib/core</module><module>extra/custom.xml</module></modules></project>`,
		"app/pom.xml":              `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>app</artifactId>` + dep + `</project>`,
		"lib/core/pom.xml":         `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version><relativePath>../../pom.xml</relativePath></parent><artifactId>core</artifactId></project>`,
		"extra/custom.xml":         `<project><groupId>t</groupId><artifactId>custom</artifactId><version>1</version></project>`,
		"broken/pom.xml":           `<project><groupId>b</groupId><artifactId>broken-root</artifactId><version>1</version><packaging>pom</packaging><modules><module>missing</module><module>there</module></modules>` + dep + `</project>`,
		"broken/there/pom.xml":     `<project><parent><groupId>b</groupId><artifactId>broken-root</artifactId><version>1</version></parent><artifactId>there</artifactId></project>`,
		"alone/deep/pom.xml":       `<project><groupId>s</groupId><artifactId>alone</artifactId><version>1</version>` + dep + `</project>`,
		"notxml/pom.xml":           `this is not a pom`,
		"vendor/third/pom.xml":     `<project><groupId>v</groupId><artifactId>vendored</artifactId><version>1</version></project>`,
		"web/package.json":         `{"name":"web","dependencies":{"left-pad":"1.3.0"}}`,
		"alone/deep/unrelated.xml": `<project><groupId>u</groupId><artifactId>unrelated</artifactId><version>1</version></project>`,
	}
}

// The trees are handed out with every pom of each and the settling's own
// verdict: the build read whole with its four poms; the build with a module
// that is not there, with the poms that were found, NOT whole; the pom on
// its own and the file that is no pom as trees of one; nothing under vendor.
func TestAWalkHandsOutThePomsOfItsMavenTrees(t *testing.T) {
	kept, res := keptTrees(t, keptTreesFixture(), 1<<20, 1)
	want := []MavenTreePoms{
		{Root: "alone/deep/pom.xml", Poms: []string{"alone/deep/pom.xml"}, Whole: true},
		{Root: "broken/pom.xml", Poms: []string{"broken/pom.xml", "broken/there/pom.xml"}, Whole: false},
		{Root: "notxml/pom.xml", Poms: []string{"notxml/pom.xml"}, Whole: false},
		{Root: "pom.xml", Poms: []string{"app/pom.xml", "extra/custom.xml", "lib/core/pom.xml", "pom.xml"}, Whole: true},
	}
	if !kept.Settled || kept.Over || !reflect.DeepEqual(kept.Trees, want) {
		t.Errorf("kept %+v\nwant settled, not over, and the trees %+v", kept, want)
	}
	// The verdict is the settling's: a tree it names as not whole is not
	// handed out as whole.
	for _, gap := range res.NotWhole {
		for _, tree := range kept.Trees {
			if tree.Root == gap.Root && tree.Whole {
				t.Errorf("the tree at %s is handed out as read whole, and the settling names it not whole (%s)", gap.Root, gap.Reason)
			}
		}
	}
	for _, tree := range kept.Trees {
		for _, p := range tree.Poms {
			if p == "vendor/third/pom.xml" || p == "alone/deep/unrelated.xml" || p == "web/package.json" {
				t.Errorf("%s is handed out as a pom of a tree", p)
			}
		}
	}

	// Asked for the trees of two poms or more, the walk hands out those,
	// and a tree of one is no part of the answer or of its cost.
	builds, _ := keptTrees(t, keptTreesFixture(), 1<<20, 2)
	if wantBuilds := []MavenTreePoms{want[1], want[3]}; !builds.Settled || builds.Over || !reflect.DeepEqual(builds.Trees, wantBuilds) {
		t.Errorf("asked for trees of two poms or more: %+v\nwant %+v", builds, wantBuilds)
	}
}

// A tree that is not whole for a reason the settling REPORTS is handed out
// as not whole: the same verdict, seen from both sides. With the module
// there, the same tree is whole.
func TestATreeTheSettlingNamesNotWholeIsHandedOutSo(t *testing.T) {
	files := map[string]string{
		"pom.xml": `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging><modules><module>app</module><module>gone</module></modules>
<dependencyManagement><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></dependencyManagement></project>`,
		"app/pom.xml": `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>app</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId></dependency></dependencies></project>`,
	}
	kept, res := keptTrees(t, files, 1<<20, 1)
	if len(res.NotWhole) != 1 || res.NotWhole[0].Root != "pom.xml" {
		t.Fatalf("the fixture's tree is not reported as not whole: %+v", res.NotWhole)
	}
	if !kept.Settled || kept.Over || len(kept.Trees) != 1 || kept.Trees[0].Whole || !reflect.DeepEqual(kept.Trees[0].Poms, []string{"app/pom.xml", "pom.xml"}) {
		t.Errorf("kept %+v; want its one tree, with the two poms found, not whole: a module could not be read", kept)
	}
	files["gone/pom.xml"] = `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>gone</artifactId></project>`
	kept, res = keptTrees(t, files, 1<<20, 1)
	if len(res.NotWhole) != 0 || len(kept.Trees) != 1 || !kept.Trees[0].Whole || !reflect.DeepEqual(kept.Trees[0].Poms, []string{"app/pom.xml", "gone/pom.xml", "pom.xml"}) {
		t.Errorf("with every module there: not whole %+v, kept %+v", res.NotWhole, kept)
	}
}

// On a walk with no PomSource the verdict is the clone's files' alone: a
// build whose parent is not in the clone is not read whole, and is handed
// out so, with its poms.
func TestATreeWhoseParentIsNotInTheCloneIsNotWholeWithoutASource(t *testing.T) {
	kept, _ := keptTrees(t, map[string]string{
		"pom.xml":     `<project><parent><groupId>far</groupId><artifactId>away</artifactId><version>3</version><relativePath/></parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging><modules><module>app</module></modules></project>`,
		"app/pom.xml": `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>app</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></project>`,
	}, 1<<20, 2)
	if !kept.Settled || len(kept.Trees) != 1 || kept.Trees[0].Whole || len(kept.Trees[0].Poms) != 2 {
		t.Errorf("kept %+v; want the one tree of two poms, not whole: nothing was asked for its parent", kept)
	}
}

// Asking changes nothing the settling returns, and a walk that was not
// asked keeps nothing.
func TestKeepingTheMavenTreesChangesNothingTheSettlingReturns(t *testing.T) {
	for name, files := range map[string]map[string]string{
		"the fixture": keptTreesFixture(),
		"a tree with managed entries": {
			"pom.xml": `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging><modules><module>app</module></modules>
<dependencyManagement><dependencies><dependency><groupId>org.x</groupId><artifactId>used</artifactId><version>1</version></dependency><dependency><groupId>org.x</groupId><artifactId>unused</artifactId><version>2</version></dependency></dependencies></dependencyManagement></project>`,
			"app/pom.xml": `<project><parent><groupId>t</groupId><artifactId>root</artifactId><version>1</version></parent><artifactId>app</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>used</artifactId></dependency></dependencies></project>`,
		},
	} {
		notAsked, plain := keptTrees(t, files, -1, 0)
		if notAsked.Settled || notAsked.Over || notAsked.Trees != nil {
			t.Errorf("%s: a walk that was not asked hands out %+v", name, notAsked)
		}
		for _, limit := range []int{1 << 20, 0} {
			for _, minPoms := range []int{1, 2} {
				_, asked := keptTrees(t, files, limit, minPoms)
				if !reflect.DeepEqual(asked, plain) {
					t.Errorf("%s: the settling returns something else on a walk asked to keep its trees (limit %d, of %d poms or more):\n asked %+v\n plain %+v", name, limit, minPoms, asked, plain)
				}
			}
		}
		if len(plain.Kept) == 0 {
			t.Errorf("%s: the settling kept no dependency: the comparison is of nothing", name)
		}
	}
}

// With no Maven dependency among the declarations the settling reads no
// tree, and the walk says the trees are NOT KNOWN: never "there are none".
func TestTheMavenTreesAreNotKnownWhenNothingOfMavensWasDeclared(t *testing.T) {
	kept, _ := keptTrees(t, map[string]string{
		"pom.xml":      `<project><groupId>t</groupId><artifactId>no-dependencies</artifactId><version>1</version></project>`,
		"package.json": `{"dependencies":{"left-pad":"1.3.0"}}`,
	}, 1<<20, 1)
	if kept.Settled || kept.Over || len(kept.Trees) != 0 {
		t.Errorf("kept %+v; want not settled: the pom declares nothing, so no tree was read", kept)
	}
}

// The limit is on what the kept paths cost: each path's text and one string
// header. At exactly that many bytes the trees are kept, at one fewer none
// is and the walk says the list was over. Nothing is ever kept in part, and
// a tree smaller than was asked for costs nothing.
func TestTheMavenTreesKeptAreBoundedByWhatTheyCost(t *testing.T) {
	costOf := func(kept MavenTreesKept) int {
		cost := 0
		for _, tree := range kept.Trees {
			for _, p := range tree.Poms {
				cost += len(p) + int(unsafe.Sizeof(p))
			}
		}
		return cost
	}
	for _, minPoms := range []int{1, 2} {
		whole, _ := keptTrees(t, keptTreesFixture(), 1<<20, minPoms)
		cost := costOf(whole)
		if cost == 0 {
			t.Fatal("the fixture keeps no path")
		}
		if at, _ := keptTrees(t, keptTreesFixture(), cost, minPoms); at.Over || !reflect.DeepEqual(at.Trees, whole.Trees) {
			t.Errorf("trees of %d poms or more, at the limit of %d bytes: %+v; want the trees kept", minPoms, cost, at)
		}
		for _, limit := range []int{cost - 1, 1, 0} {
			under, _ := keptTrees(t, keptTreesFixture(), limit, minPoms)
			if !under.Settled || !under.Over || len(under.Trees) != 0 {
				t.Errorf("trees of %d poms or more, at a limit of %d bytes (they cost %d): %+v; want settled, over, and no tree", minPoms, limit, cost, under)
			}
		}
	}
	// The trees of one pom are no part of the cost of a request for builds:
	// a clone of many lone poms and one small build is not "over" for them.
	files := map[string]string{
		"build/pom.xml":   `<project><groupId>t</groupId><artifactId>b</artifactId><version>1</version><packaging>pom</packaging><modules><module>m</module></modules></project>`,
		"build/m/pom.xml": `<project><parent><groupId>t</groupId><artifactId>b</artifactId><version>1</version></parent><artifactId>m</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></project>`,
	}
	for i := 0; i < 40; i++ {
		files[fmt.Sprintf("lone%02d/pom.xml", i)] = fmt.Sprintf(`<project><groupId>l</groupId><artifactId>lone%d</artifactId><version>1</version></project>`, i)
	}
	buildCost := len("build/pom.xml") + len("build/m/pom.xml") + 2*int(unsafe.Sizeof(""))
	if kept, _ := keptTrees(t, files, buildCost, 2); kept.Over || len(kept.Trees) != 1 || kept.Trees[0].Root != "build/pom.xml" {
		t.Errorf("forty lone poms and one build, asked for builds at the build's own cost (%d bytes): %+v; want the build kept", buildCost, kept)
	}
	if kept, _ := keptTrees(t, files, buildCost, 1); !kept.Over {
		t.Errorf("the same clone asked for every tree at that limit: %+v; want over", kept)
	}
}

// A kept path is a string of its own. filepath.Rel answers with a piece of
// the absolute path it was handed, and a kept piece would hold that whole
// path, and so the walk's memory, for as long as it is kept (review round 1
// of 0.30.5: 144 bytes were held for each 14 the limit counted).
func TestAKeptPathHoldsNothingOfTheWalk(t *testing.T) {
	w, _ := keptWalk(t, keptTreesFixture(), 1<<20, 1)
	kept := w.MavenTrees()
	absolute := map[string]string{}
	for _, abs := range w.pom.pomFiles {
		rel, err := filepath.Rel(w.pom.root, abs)
		if err != nil {
			t.Fatal(err)
		}
		absolute[filepath.ToSlash(rel)] = abs
	}
	checked := 0
	for _, tree := range kept.Trees {
		for _, p := range append([]string{tree.Root}, tree.Poms...) {
			abs, ok := absolute[p]
			if !ok || !strings.HasSuffix(filepath.ToSlash(abs), p) {
				t.Fatalf("%s is kept and is no pom the walk listed", p)
			}
			checked++
			// The same bytes in memory: the kept path is a piece of the
			// walk's own absolute path.
			if unsafe.StringData(p) == unsafe.StringData(abs[len(abs)-len(p):]) {
				t.Errorf("the kept path %s is a piece of the walk's path %s: it keeps that whole path in memory", p, abs)
			}
		}
	}
	if checked < 10 {
		t.Fatalf("%d kept paths checked", checked)
	}
}

// PomKind is the roster's own name for the kind that reads a Maven pom: the
// kind a pom is claimed as, and no other file's.
func TestPomKindIsTheRostersKindOfAPom(t *testing.T) {
	poms := 0
	for _, k := range Roster() {
		if k.Name == PomKind {
			poms++
			if k.Ecosystem != "maven" {
				t.Errorf("the kind named %q is of the ecosystem %q", PomKind, k.Ecosystem)
			}
		}
	}
	if poms != 1 {
		t.Fatalf("%d kinds of the roster are named %q", poms, PomKind)
	}
	for path, want := range map[string]bool{"pom.xml": true, "a/b/pom.xml": true, "a/POM.XML": false, "a/pom.xml.bak": false, "a/build.gradle": false, "a/custom.xml": false} {
		kind, claimed := DeclaredKind(path, Options{DevBuildDeps: true, GitHubActionsDeps: true})
		if got := claimed && kind == PomKind; got != want {
			t.Errorf("%s: claimed as the pom kind: %v (kind %q, claimed %v), want %v", path, got, kind, claimed, want)
		}
	}
}
