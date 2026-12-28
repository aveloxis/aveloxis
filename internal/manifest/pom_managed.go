// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"sort"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// MavenManaged is what SettleMavenManaged decides about a repository's
// declared Maven dependencies.
type MavenManaged struct {
	// Kept are the dependencies to inventory: everything that is not a
	// dependencyManagement entry, the entries of trees not read whole, and,
	// in a tree read whole, an entry that a module may take for a
	// dependency it inherits (a pom above the entry's declares it with no
	// version of its own).
	Kept []model.LibyearDep
	// Unused are the other entries of trees read whole whose version was
	// applied to no dependency (unused, or used at an overriding version),
	// and BOM imports' own coordinates. Each is recorded as a note, not a
	// row.
	Unused []model.LibyearDep
	// NotWhole names each tree that holds managed entries and was not read
	// whole, with why. Its entries are in Kept.
	NotWhole []MavenTreeGap
	// TreeHosts names each tree whose parent and BOM chains used fetched
	// poms, with the repository hosts they came from (0.29.185). A tree can
	// depend on a host with no dependency row saying so.
	TreeHosts []MavenTreeHosts
	// Extensions names each tree whose build has a .mvn/extensions.xml, with
	// the coordinates it lists (0.29.29x). An extension is code that runs
	// inside Maven and may change a model; nothing is decided from the list
	// (mvnExtensionsChangeNothing), which is recorded for whoever does.
	Extensions []MavenTreeExtensions
}

// MavenTreeExtensions is one Maven tree and the build extensions it names.
type MavenTreeExtensions struct {
	Root       string   `json:"root"`
	Extensions []string `json:"extensions"`
}

// MavenTreeHosts is one Maven tree and the repository hosts its chains used.
type MavenTreeHosts struct {
	Root  string   `json:"root"`
	Hosts []string `json:"hosts"`
}

// MavenTreeGap is one Maven tree that was not read whole.
type MavenTreeGap struct {
	Root   string `json:"root"`   // the tree's root-most pom, relative to the clone
	Reason string `json:"reason"` // why it is not whole
}

// mavenTreeGap is why a Maven tree is not read whole. These constants are
// the ONE list of the reasons SettleMavenManaged gives: it files a reason by
// its constant (gapOf), never by a text of its own, so a reason that is not
// listed here cannot be given, and the process that takes the result of the
// one that read the clone refuses any other text (internal/collector,
// manifestCheck.part). The text of each (mavenTreeGapTexts) is what
// is stored (repo_dependency_coverage.maven_trees_not_whole) and what
// docs/schema.md and docs/architecture/analysis.md list; a test reads both
// pages against MavenTreeGapReasons.
type mavenTreeGap uint8

const (
	gapNone mavenTreeGap = iota
	// A pom of the tree is there and could not be read or parsed.
	gapPomUnread
	// The parents of a pom were not followed to a pom with no parent.
	gapParentNotObtained
	// A <modules> entry names a pom that could not be read.
	gapModuleUnread
	// The build names extensions; given only where an extension is taken
	// to change a model (mvnExtensionsChangeNothing false).
	gapExtensions
	// A profile of a pom holds at least one dependencyManagement entry,
	// whatever the profile's state (mvnProfileManagementLeavesTreeNotWhole).
	// The entries of a profile that is part of the build ARE applied to
	// the versions and scopes read; the tree is still not read whole.
	gapProfileManagement
	// The build's .mvn files were there and could not be read, or say
	// something this reader does not model (mvnBuild.unread).
	gapCommandLineUnread
	// A profile of a pom's chain, or an import, rests on a value of the
	// building machine.
	gapProfileOfTheMachine
	// An import's coordinates are not known, or its pom was not obtained.
	gapBOMNotObtained
	// An import's coordinates are those of more than one pom of the clone.
	gapBOMAmbiguous
	// An imported pom's own parents or imports were not read to their end.
	gapBOMNotWhole
	// mavenTreeGaps is how many there are, gapNone included.
	mavenTreeGaps
)

// mavenTreeGapTexts are the reasons as stored, by constant.
//
// One text was changed in 0.30.4: gapProfileManagement read
// "dependencyManagement inside a profile is not applied", which stopped
// being so when the stages began to apply a profile's entries. A stored
// row keeps the text it was written with until its repository is analysed
// again (the column is written whole at each analysis), and no migration
// rewrites one for a wording: nothing reads a reason to decide anything.
// The one compare is the worker's, of what the process that read the clone
// sends against MavenTreeGapReasons, and that process is this program at
// this version and build (internal/collector, ManifestChildMain).
var mavenTreeGapTexts = [mavenTreeGaps]string{
	gapPomUnread:           "a pom could not be read or parsed",
	gapParentNotObtained:   "a parent pom could not be obtained",
	gapModuleUnread:        "a module could not be read",
	gapExtensions:          "the build runs extensions (.mvn/extensions.xml), which may change its models",
	gapProfileManagement:   "a profile holds dependencyManagement entries",
	gapCommandLineUnread:   "the build's command line (.mvn) could not be read",
	gapProfileOfTheMachine: "a profile's activation depends on the machine that builds",
	gapBOMNotObtained:      "an imported BOM could not be obtained",
	gapBOMAmbiguous:        "a BOM import matches more than one pom of the repository",
	gapBOMNotWhole:         "an imported BOM could not be read whole",
}

// MavenTreeGapReasons lists every reason a MavenTreeGap can carry, in the
// order of the constants: the texts SettleMavenManaged can give with the
// decisions this package is built with (the extensions reason is not given
// while an extension is taken to change no row).
func MavenTreeGapReasons() []string {
	var out []string
	for g := gapNone + 1; g < mavenTreeGaps; g++ {
		if g == gapExtensions && mvnExtensionsChangeNothing {
			continue
		}
		out = append(out, mavenTreeGapTexts[g])
	}
	return out
}

// SettleMavenManaged takes dependencyManagement entries out of the
// inventory (v0.29.183). An entry is not a dependency:
// it says which version a dependency WOULD get. deps are every declared
// dependency of the repository, each with its ManifestPath relative to the
// clone.
//
// Only for a tree read whole. A tree is a pom, the poms its <modules> name,
// and every pom whose verified parent chain reaches one of them; a pom with
// neither is its own tree. It is not whole for one of the reasons of
// mavenTreeGap, the one list of them: a pom, a module, a parent or an
// imported BOM that could not be read or obtained, an imported BOM not read
// whole itself, a BOM import that is ambiguous, dependencyManagement inside
// a profile, a command line that could not be read, or a profile of a
// pom's chain whose activation is the building machine's and that would
// change something (0.29.277). A module that was not seen may be the user
// of an entry, so that tree's entries stay inventoried and no note is
// written for it. Other trees of the repository are unaffected (a broken
// fixture is its own tree).
//
// In a tree read whole, an entry whose version a declared dependency took
// leaves no row and no note (that dependency is its row); an entry that a
// module may take for a dependency it inherits stays inventoried
// (mayBeInherited, 0.30.4), and so does one that a dependency left with no
// version may yet take in some build (mayYetTake, 0.30.4); every other
// entry, and a BOM import's own coordinates, is noted as unused.
//
// A pom with several reasons keeps the last one found, and a tree is named
// with the reason of the first such pom in byte order of the paths.
func (w *Walk) SettleMavenManaged(deps []model.LibyearDep) MavenManaged {
	var res MavenManaged
	// Any Maven dependency at all: a tree with no managed entry of its own
	// still has hosts to record (its parent was fetched).
	anyMaven := false
	for _, d := range deps {
		if d.Manager == "maven" {
			anyMaven = true
			break
		}
	}
	if !anyMaven {
		res.Kept = deps
		return res
	}
	t := w.pom
	t.indexTree()

	// Union-find over pom paths.
	parent := map[string]string{}
	var find func(string) string
	find = func(p string) string {
		if q, ok := parent[p]; ok && q != p {
			r := find(q)
			parent[p] = r
			return r
		}
		parent[p] = p
		return p
	}
	union := func(a, b string) { parent[find(a)] = find(b) }

	// A BOM is whole when its own parent chain was followed to its end and
	// every BOM its chain imports was obtained and is whole. Looking for
	// the BOM itself alone is not enough: a tree would be reported whole,
	// and its managed entries noted as unused, while a version of one of its
	// dependencies had been withheld because a pom BEHIND the BOM (its
	// parent, a BOM it imports) could not be obtained. The verdict agrees
	// with what the questions do (mvnEffective.managedVersion): a tree that is whole
	// has had nothing withheld. Decided once per BOM for the walk.
	//
	// height is how many BOMs deep the imports below a BOM go, itself
	// counted: a question follows imports pomChainLimit deep and no deeper
	// (mvnEffective.ask), so a pom whose import is higher than that has
	// imports no question reaches, and is not whole. Both facts are the
	// BOM's own, whatever depth it is met at (a verdict worked out with the
	// depth the BOM was first met at, remembered for every other, and
	// counting one level more than the questions do, made a tree whole at
	// exactly one depth though a later BOM's version had been stored in
	// place of the deeper one's).
	type bomFacts struct {
		whole  bool
		height int
		done   bool
	}
	facts := map[*mvnEffective]*bomFacts{}
	var bomOf func(be *mvnEffective, b *mvnBuild) *bomFacts
	bomOf = func(be *mvnEffective, b *mvnBuild) *bomFacts {
		if f, ok := facts[be]; ok {
			// Met again inside itself (not done): a cycle of imports, which
			// Maven refuses to build and a question does not see past
			// (mvnAsk.within). Every BOM of the cycle is not whole.
			if !f.done {
				return &bomFacts{}
			}
			return f
		}
		f := &bomFacts{whole: true, height: 1}
		facts[be] = f
		if be.tailGap != "" || be.tailUnknown != "" || !t.chainIsWhole(be.chain[0]) {
			f.whole = false
		}
		for _, l := range be.layers {
			if l.undecided() {
				f.whole = false
			}
			for n := 0; n < l.index().count(); n++ {
				switch imports, why := be.importIs(l.entry(l.index().pos(n))); {
				case why != "":
					f.whole = false
					continue
				case !imports:
					continue // an entry of the list in this model
				}
				c := be.importAt(nil, l, n)
				if c.why != "" {
					f.whole = false
					continue
				}
				next, _, _ := t.obtain(c.group, c.artifact, c.version, pomAsker{from: l.raw.path, reading: be.chain[0].path, declared: be.declared, unasked: be.unasked})
				if next == nil {
					f.whole = false
					continue
				}
				ne := t.effective(next, be.importRole(), b)
				if ne == nil {
					f.whole = false
					continue
				}
				below := bomOf(ne, b)
				if !below.whole {
					f.whole = false
				}
				if below.height+1 > f.height {
					f.height = below.height + 1
				}
			}
		}
		f.done = true
		return f
	}
	bomWhole := func(be *mvnEffective, b *mvnBuild) bool {
		f := bomOf(be, b)
		return f.whole && f.height <= pomChainLimit
	}

	gapOf := map[string]mavenTreeGap{} // a member pom -> why its tree is not whole
	hostsOf := map[string][]string{}   // a member pom -> the hosts its chains used
	extensionsOf := map[string][]string{}
	for _, p := range t.pomFiles {
		find(p)
		m := t.model(p)
		if m == nil {
			gapOf[p] = gapPomUnread
			continue
		}
		b := t.buildOfPom(m)
		e := t.effective(m, mvnRoleBuild, b)
		hostsOf[p] = chainHosts(e.chain)
		for _, c := range e.chain[1:] {
			if !strings.HasPrefix(c.path, "remote:") {
				union(p, c.path)
			}
		}
		if !t.chainIsWhole(m) {
			gapOf[p] = gapParentNotObtained
		}
		for _, mod := range t.modulesOf(m) {
			target := modulePom(p, mod)
			union(p, target)
			if t.model(target) == nil {
				gapOf[p] = gapModuleUnread
			}
		}
		if len(b.extensions) > 0 {
			extensionsOf[p] = b.extensions
			if !mvnExtensionsChangeNothing {
				gapOf[p] = gapExtensions
			}
		}
		if m.profileManagement && mvnProfileManagementLeavesTreeNotWhole {
			gapOf[p] = gapProfileManagement
		}
		if b.unread != "" {
			// The build's own .mvn files were there and could not be read:
			// every value that rests on a property or a profile is withheld.
			gapOf[p] = gapCommandLineUnread
		}
		for _, l := range e.layers {
			// A profile of the chain whose state is the building machine's:
			// what it would set, manage or import is withheld from this
			// pom's dependencies, so which entry each of them uses is not
			// known, and the tree's entries stay inventoried.
			if l.undecided() {
				gapOf[p] = gapProfileOfTheMachine
			}
			// EVERY import the pom declares: one that leads nowhere is what
			// makes the tree not whole.
			for n := 0; n < l.index().count(); n++ {
				switch imports, why := e.importIs(l.entry(l.index().pos(n))); {
				case why != "":
					// Whether it imports is not known: told as an import
					// whose coordinates are not known is (below).
					gapOf[p] = gapProfileOfTheMachine
					if why != model.VersionReasonProfileNotDetermined {
						gapOf[p] = gapBOMNotObtained
					}
					continue
				case !imports:
					continue // an entry of the list in this model
				}
				c := e.importAt(nil, l, n)
				if c.why != "" {
					gapOf[p] = gapProfileOfTheMachine
					if c.why != model.VersionReasonProfileNotDetermined {
						gapOf[p] = gapBOMNotObtained
					}
					continue
				}
				if _, ambiguous := t.byCoordinates(c.group, c.artifact, c.version, l.raw.path, e.chain[0].path); ambiguous {
					gapOf[p] = gapBOMAmbiguous
					continue
				}
				bom, _, _ := t.obtain(c.group, c.artifact, c.version, pomAsker{from: l.raw.path, reading: e.chain[0].path, declared: e.declared, unasked: e.unasked})
				if bom == nil {
					gapOf[p] = gapBOMNotObtained
					continue
				}
				if strings.HasPrefix(bom.path, "remote:") {
					bomChain, _, _ := t.stagedChain(bom)
					hostsOf[p] = mergeHosts(hostsOf[p], chainHosts(bomChain))
				}
				// Whole only if its own chain and its own imports are, and its
				// imports go no deeper than a question follows them.
				if be := t.effective(bom, mvnRoleImport, b); be == nil || !bomWhole(be, b) {
					gapOf[p] = gapBOMNotWhole
				}
			}
		}
	}
	treeGap := map[string]mavenTreeGap{}
	members := map[string][]string{}
	for _, p := range t.pomFiles {
		root := find(p)
		members[root] = append(members[root], p)
	}
	gapped := make([]string, 0, len(gapOf))
	for p := range gapOf {
		gapped = append(gapped, p)
	}
	sort.Strings(gapped) // a tree with two gaps reports the same one every time
	for _, p := range gapped {
		if root := find(p); treeGap[root] == gapNone {
			treeGap[root] = gapOf[p]
		}
	}
	// 0.30.5: a walk that was asked keeps the poms of its trees
	// (KeepMavenTrees). Read-only: nothing below depends on it.
	w.keepTrees(members, treeGap)

	abs := func(d model.LibyearDep) string {
		return filepath.Clean(filepath.Join(t.root, filepath.FromSlash(d.ManifestPath)))
	}
	// What each tree's dependencies really take: name and version.
	used := map[string]map[string]bool{}
	// versionless are, by the pom that declares them, the names of the
	// dependencies that write no version of their own: one whose version
	// was managed, or was not worked out. A module below such a pom
	// inherits the declaration, and takes for it the version its OWN
	// effective dependencyManagement gives (mayBeInherited). One name per
	// such row, kept for this call.
	versionless := map[string]map[string]bool{}
	for _, d := range deps {
		if d.Manager != "maven" || d.ManagedEntry {
			continue
		}
		path := abs(d)
		root := find(path)
		if used[root] == nil {
			used[root] = map[string]bool{}
		}
		used[root][d.Name+"|"+d.Version] = true
		if d.Version == "" || d.VersionSource == SourceManaged {
			if versionless[path] == nil {
				versionless[path] = map[string]bool{}
			}
			versionless[path][d.Name] = true
		}
	}
	// mayYetTake: by tree, the entries that a dependency left with NO
	// version may take in some build, as the reading of its pom recorded
	// (pomTree.noteTakes): by name ("name") where which entry manages the
	// dependency is not known, and by name and version ("name|version")
	// where an entry that was read would give it that version. "No
	// dependency took its version" is not known of such an entry, so it is
	// not noted as unused. A dependency that an entry manages in every
	// build, though at no version that is known, records nothing: no other
	// entry is its (Maven 3.10.3 refuses a pom whose own entry for the
	// dependency writes no version, whatever its parent manages it at).
	// The records are those of the poms this walk read, whether or not
	// their rows are among deps: a manifest whose rows could not be handed
	// over still has its dependencies.
	mayYetTake := map[string]map[string]bool{}
	for path, takes := range t.mayTake {
		root := find(path)
		if mayYetTake[root] == nil {
			mayYetTake[root] = map[string]bool{}
		}
		for name := range takes.open {
			mayYetTake[root][name] = true
		}
		for name, versions := range takes.versions {
			for version := range versions {
				mayYetTake[root][name+"|"+version] = true
			}
		}
	}
	// mayBeInherited reports an entry that a module may take for a
	// dependency it INHERITS: a pom above the entry's pom, in its chain of
	// parents, declares a dependency of the entry's name with no version of
	// its own. The entry's pom and every module below it then have that
	// dependency, managed by the nearest entry, which for them is this one
	// or one nearer still (Maven 3.10.3: a parent that declares g:m and
	// manages it at 1.1, under a child that manages it at 2.2, gives the
	// child's module "g:m:jar:2.2" and its own other modules
	// "g:m:jar:1.1"). The reader stores an inherited dependency once, as a
	// row of the pom that declares it, so no row has the entry's version;
	// the entry is not unused for that. By name alone: an entry of another
	// type or classifier than the declaration's is kept too, and so is a
	// second entry of the same pom for it. A parent fetched from a
	// repository has no rows here, and what it declares is not seen.
	//
	// One lookup for each pom of the entry's chain, which is pomChainLimit
	// poms at most.
	mayBeInherited := func(d model.LibyearDep) bool {
		m := t.model(abs(d))
		if m == nil {
			return false
		}
		chain, _, _ := t.stagedChain(m)
		for _, above := range chain[1:] {
			if versionless[filepath.Clean(above.path)][d.Name] {
				return true
			}
		}
		return false
	}
	holdsManaged := map[string]bool{}
	for _, d := range deps {
		if d.Manager != "maven" || !d.ManagedEntry {
			res.Kept = append(res.Kept, d)
			continue
		}
		root := find(abs(d))
		holdsManaged[root] = true
		switch {
		case treeGap[root] != gapNone:
			res.Kept = append(res.Kept, d)
		case d.BOMImport:
			res.Unused = append(res.Unused, d)
		case used[root][d.Name+"|"+d.Version]:
			// A dependency took exactly this version: that dependency is
			// its row, and the entry leaves neither a row nor a note.
		case mayBeInherited(d):
			// It stays inventoried, as the entries of a tree that is not
			// whole do: a module may be built with its version.
			res.Kept = append(res.Kept, d)
		case mayYetTake[root][d.Name] || mayYetTake[root][d.Name+"|"+d.Version]:
			// A dependency whose version is not decided may take it.
			res.Kept = append(res.Kept, d)
		default:
			res.Unused = append(res.Unused, d)
		}
	}
	for root, why := range treeGap {
		if holdsManaged[root] {
			res.NotWhole = append(res.NotWhole, MavenTreeGap{Root: t.rootMost(members[root], root), Reason: mavenTreeGapTexts[why]})
		}
	}
	sort.Slice(res.NotWhole, func(i, j int) bool { return res.NotWhole[i].Root < res.NotWhole[j].Root })
	treeHosts := map[string][]string{}
	for p, hosts := range hostsOf {
		if len(hosts) > 0 {
			treeHosts[find(p)] = mergeHosts(treeHosts[find(p)], hosts)
		}
	}
	// Every extension the builds of a tree name, each once, its poms taken
	// in byte order: a tree two builds with different extensions.xml build
	// has both lists, the same ones every time (keeping the first list met
	// in the map's order gave another answer from one run to the next).
	treeExtensions := map[string][]string{}
	extensionSeen := map[string]map[string]bool{}
	extensionPaths := make([]string, 0, len(extensionsOf))
	for p := range extensionsOf {
		extensionPaths = append(extensionPaths, p)
	}
	sort.Strings(extensionPaths)
	for _, p := range extensionPaths {
		root := find(p)
		if extensionSeen[root] == nil {
			extensionSeen[root] = map[string]bool{}
		}
		for _, ext := range extensionsOf[p] {
			if !extensionSeen[root][ext] {
				extensionSeen[root][ext] = true
				treeExtensions[root] = append(treeExtensions[root], ext)
			}
		}
	}
	for root, list := range treeExtensions {
		res.Extensions = append(res.Extensions, MavenTreeExtensions{Root: t.rootMost(members[root], root), Extensions: list})
	}
	sort.Slice(res.Extensions, func(i, j int) bool { return res.Extensions[i].Root < res.Extensions[j].Root })
	for root, hosts := range treeHosts {
		res.TreeHosts = append(res.TreeHosts, MavenTreeHosts{Root: t.rootMost(members[root], root), Hosts: hosts})
	}
	sort.Slice(res.TreeHosts, func(i, j int) bool { return res.TreeHosts[i].Root < res.TreeHosts[j].Root })
	return res
}

// mvnProfileManagementLeavesTreeNotWhole is the decision (PROVISIONAL, the
// owner may change it) that a tree with dependencyManagement inside a
// profile is not read whole, as before the stages, whatever the profile's
// state: its managed entries stay inventoried. The stages DO apply such
// management, and know whether the profile's state is known
// (mvnInjected.undecided, knownProfileManagement): with this false, only a
// profile whose state is not known keeps the tree from being whole.
const mvnProfileManagementLeavesTreeNotWhole = true

// chainIsWhole reports that the parents of m were followed to a pom with no
// parent.
func (t *pomTree) chainIsWhole(m *pomModel) bool {
	t.stagedChain(m)
	return t.chains[m].whole
}

// rootMost names a tree by its shallowest pom, relative to the clone.
func (t *pomTree) rootMost(members []string, fallback string) string {
	best := fallback
	if len(members) > 0 {
		best = members[0]
	}
	depth := func(p string) int { return strings.Count(filepath.ToSlash(p), "/") }
	for _, p := range members {
		if depth(p) < depth(best) || (depth(p) == depth(best) && p < best) {
			best = p
		}
	}
	if rel, err := filepath.Rel(t.root, best); err == nil {
		return filepath.ToSlash(rel)
	}
	return filepath.ToSlash(best)
}
