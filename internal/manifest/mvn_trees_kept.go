// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"reflect"
	"sort"
	"strings"
)

// The poms of the Maven trees a walk settled, handed out (0.30.5).
//
// SettleMavenManaged works out which poms of the clone form one tree, and
// whether that tree was read whole, to decide what becomes of its
// dependencyManagement entries. Both facts were kept for the length of that
// call and let go. A caller that wants them (the analysis's reading of
// declared package names, which counts "a module of a build read whole"
// apart from a manifest that merely lies in the clone) asks for them BEFORE
// the settling, with KeepMavenTrees, and reads them after it, with
// MavenTrees. A walk that was not asked keeps nothing and settles exactly as
// it did before 0.30.5.
//
// It is read-only: nothing here decides a row, a version or a note.

// MavenTreePoms is one Maven tree and the poms it is made of.
type MavenTreePoms struct {
	// Root is the tree's root-most pom, relative to the clone, as
	// MavenTreeGap and MavenTreeHosts name a tree.
	Root string
	// Poms are every pom of the tree, Root among them, relative to the
	// clone and '/'-separated, in byte order. A pom a <module> entry names
	// by its file (not a pom.xml) is one of them. Each is a string of its
	// own: it holds no other text of the walk in memory.
	Poms []string
	// Whole: the tree was read whole. That is SettleMavenManaged's own
	// verdict, the one its managed entries are settled by: no reason of
	// mavenTreeGap holds for any pom of the tree. On a walk with no
	// PomSource it is the verdict of the clone's files alone: a tree whose
	// parent or imported BOM is not in the clone is then not whole.
	Whole bool
}

// MavenTreesKept is what a walk kept of its Maven trees.
type MavenTreesKept struct {
	// Trees are the trees the walk was asked for (KeepMavenTrees: those of
	// at least so many poms), whole or not, in the order of their roots. A
	// tree is a pom, the poms its <modules> name and every pom whose
	// verified parent chain reaches one of them; a pom with neither is a
	// tree of one (SettleMavenManaged).
	Trees []MavenTreePoms
	// Settled: SettleMavenManaged worked the trees out on this walk. It is
	// false for a walk that was not asked to keep them, for one not settled
	// yet, and for one whose declared dependencies hold none of Maven's:
	// SettleMavenManaged then returns before it reads any tree, and which
	// poms form one is NOT KNOWN, which is not "no tree".
	Settled bool
	// Over: the trees asked for were more than the walk was asked to keep.
	// None is kept (a part of the list would read as all of it), and Trees
	// is empty.
	Over bool
}

// mavenTreesKeep is a walk's request to keep its Maven trees, and what was
// kept.
type mavenTreesKeep struct {
	// limit is the most the kept paths may cost, in bytes: for each kept
	// pom its path's text and one string header (mavenTreePathHeader). It
	// is the bound on the MEMORY the kept trees hold once the walk is
	// closed (each path is its own copy, so nothing else of the walk stays
	// alive through it), and through it on the work of keeping: one pass
	// over the poms of the trees asked for, each path made relative and
	// copied once, each tree's paths sorted.
	limit int
	// minPoms: a tree of fewer poms is not kept and costs nothing of the
	// limit.
	minPoms int
	kept    MavenTreesKept
}

// mavenTreePathHeader is what a kept path costs beyond its text: the string
// header a slice of paths holds for it.
var mavenTreePathHeader = int(reflect.TypeFor[string]().Size())

// KeepMavenTrees asks the walk to keep, when SettleMavenManaged next runs,
// the poms of its Maven trees of at least minPoms poms, whole or not, as
// long as they cost no more than limit bytes together (the text of each
// path and one string header: mavenTreesKeep.limit says what that bounds).
// With limit <= 0 nothing can be kept, and the answer is Over for any such
// tree at all. Call it before the settling.
func (w *Walk) KeepMavenTrees(limit, minPoms int) {
	w.trees = &mavenTreesKeep{limit: limit, minPoms: minPoms}
}

// MavenTrees is what the walk kept (KeepMavenTrees); the zero value, with
// Settled false, when it was not asked or has not settled.
func (w *Walk) MavenTrees() MavenTreesKept {
	if w.trees == nil {
		return MavenTreesKept{}
	}
	return w.trees.kept
}

// keepTrees is SettleMavenManaged handing over what it worked out: members
// are the poms of each tree by the tree's key, and treeGap why a tree is
// not whole (gapNone: it is). Nothing is done for a walk that was not
// asked, and neither map is changed.
func (w *Walk) keepTrees(members map[string][]string, treeGap map[string]mavenTreeGap) {
	if w.trees == nil {
		return
	}
	t := w.pom
	kept := MavenTreesKept{Settled: true}
	cost := 0
	for key, poms := range members {
		if len(poms) < w.trees.minPoms {
			continue
		}
		tree := MavenTreePoms{Poms: make([]string, 0, len(poms)), Whole: treeGap[key] == gapNone}
		root := t.rootMost(poms, key)
		for _, p := range poms {
			rel := filepath.ToSlash(p)
			if r, err := filepath.Rel(t.root, p); err == nil {
				rel = filepath.ToSlash(r)
			}
			if cost += len(rel) + mavenTreePathHeader; cost > w.trees.limit {
				w.trees.kept = MavenTreesKept{Settled: true, Over: true}
				return
			}
			// A copy: filepath.Rel answers with a piece of the absolute
			// path it was given, which would keep that whole path, and
			// through it what the walk held, alive for as long as the kept
			// path is (0.30.5, review round 1: 144 bytes held for each 14
			// counted).
			tree.Poms = append(tree.Poms, strings.Clone(rel))
			if rel == root {
				// The root is one of the tree's poms, spelled as here
				// (rootMost picks it among them and makes it relative the
				// same way): the same copy names it, and no other is made.
				tree.Root = tree.Poms[len(tree.Poms)-1]
			}
		}
		sort.Strings(tree.Poms)
		kept.Trees = append(kept.Trees, tree)
	}
	sort.Slice(kept.Trees, func(i, j int) bool { return kept.Trees[i].Root < kept.Trees[j].Root })
	w.trees.kept = kept
}
