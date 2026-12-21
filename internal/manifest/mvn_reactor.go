// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A dependency on a module of the same build (0.30.4; summary/43 §20 item
// 6). Maven resolves an artifact that a project of the reactor has from that
// project (its ReactorReader, the build's workspace reader), and never asks a
// package repository for it. Such a dependency is still a row, with the
// version and the purl it always had, and it is still looked up: this only
// says, on the row, that the version is the build's own
// (model.LibyearDep.ReactorVersion), and the analysis then stores a
// registry's "not found" for it as built_in_repository instead of
// not_on_registry. Every other answer is stored as for any dependency.
//
// Nothing here changes how a pom is read: the rows are valued first, and the
// mark is set over the answers the tree already holds (the coordinates index
// byCoord, the builds of buildOf, the roots indexRoots worked out). It is set
// only where every part is decided:
//
//   - the dependency's group, artifact and version are values the reader
//     gives, with no reference left and no reason for a withheld version;
//   - exactly one pom of the declaring pom's build (buildOf) has those
//     coordinates (byCoordinates, the rule a BOM imported from the reactor is
//     found by), and it is not the declaring pom itself;
//   - that module is in the reactor of EVERY build the declaring pom may be
//     read in: each root that builds the pom, for sure or maybe (through a
//     profile whose state is not known), builds the module for sure, and the
//     declaring pom is not past indexRoots' bound (its roots are then not
//     all recorded);
//   - the command line of each of those builds is read and builds every
//     project its <modules> entries list (no -pl, -rf, -N, or -f naming a
//     pom, in its maven.config);
//   - the module's coordinates are the same in each of those builds: written
//     as they are (no reference in its own or its parent element's group and
//     version), or, when one rests on a property, worked out (byCoord) in a
//     build context equal to the context of each of those roots.
//
// Anything else is not marked. A build Maven refuses outright (a <module>
// naming a directory that is not there, a cycle of modules) is not modelled
// here: its modules are still marked.
//
// Cost: one map lookup per row, and per distinct module a pom's rows name,
// one pass over the pom's roots and the module's (the per-pom memo below):
// O(rows + modules named x (roots of the pom + roots of the module)) per
// pom, bounded by indexRoots' own bounds on roots (mvnRootContexts a pom,
// mvnRootEntries in all), which it has already walked. Measured in the
// 0.30.4 review on hostile shapes (256 aggregators, 200 modules): the whole
// read went from 4.87 s to 7.31 s, 1.4 to 1.5 times the reader's own cost.
// Nothing is memoised across poms.

// markReactorModules sets ReactorVersion on each row of the pom at path that
// names a module of its own build (reactorModule). A pom the tree could not
// read, read by its text alone, has no build to look in.
func (t *pomTree) markReactorModules(path string, deps []model.LibyearDep) []model.LibyearDep {
	if t.model(path) == nil {
		return deps
	}
	// By module path: whether the module is in the reactor of every build
	// of this pom, with the same coordinates. The same for every row of the
	// pom that names it.
	inReactor := map[string]bool{}
	for i := range deps {
		if t.reactorModule(path, deps[i], inReactor) {
			deps[i].ReactorVersion = deps[i].Version
		}
	}
	return deps
}

// reactorModule reports whether dep, a row of the pom at path, names a module
// of the pom's own build at that module's version, by the rules above.
//
// The row's version is decided when it is there: the stages give no row a
// version and a reason together (a withheld version is taken away), and
// pomNoReferenceStored has taken away every version still holding a
// reference. byCoordinates refuses an empty part and a reference in any
// part. model.LibyearDep.BuiltByTheRepository checks the version and the
// reason again where the mark is used.
func (t *pomTree) reactorModule(path string, dep model.LibyearDep, inReactor map[string]bool) bool {
	group, artifact, ok := strings.Cut(dep.Name, ":")
	if !ok {
		return false
	}
	module, _ := t.byCoordinates(group, artifact, dep.Version, path, "")
	if module == nil {
		return false
	}
	pomPath, modulePath := filepath.Clean(path), filepath.Clean(module.path)
	if modulePath == pomPath {
		// A pom that depends on itself: Maven refuses the build (a cycle).
		return false
	}
	if answer, done := inReactor[modulePath]; done {
		return answer
	}
	answer := t.inEveryReactorOf(pomPath, module)
	inReactor[modulePath] = answer
	return answer
}

// inEveryReactorOf reports whether the module is built, with the same
// coordinates, by every build the pom at pomPath is read in.
func (t *pomTree) inEveryReactorOf(pomPath string, module *pomModel) bool {
	modulePath := filepath.Clean(module.path)
	t.indexRoots()
	if t.rootsPast[pomPath] {
		// Past the bound only some of the pom's roots are recorded, so
		// "each of its roots builds the module" cannot be read from them.
		return false
	}
	// The roots that build the module for sure. Only those count: a root
	// that builds it only through a profile whose state is not known may
	// build the pom without it. A module past the bound has only some of
	// its roots recorded, each of them true: that can leave a root of the
	// pom out of the set (not marked), never put one in.
	builtBy := map[string]bool{}
	for _, r := range t.rootPomsOf(modulePath) {
		builtBy[r] = true
	}
	// The context byCoord worked the module's coordinates out in
	// (stagedCoordinates), needed only when a part rests on a property.
	var indexed *mvnBuild
	if !coordinatesWrittenAsTheyAre(module) {
		indexed = t.builds.at(filepath.Dir(modulePath))
	}
	// Every build the pom may be read in: the roots that build it for sure
	// and those that may (possibleRootsOf), as buildOfPom reads it.
	roots := append(append([]string(nil), t.rootPomsOf(pomPath)...), t.possibleRootsOf(pomPath)...)
	if len(roots) == 0 {
		// Never so (a pom with no root is its own: rootPomsOf); an empty
		// list would make the loop below true of nothing.
		return false
	}
	for _, r := range roots {
		if !builtBy[r] {
			return false
		}
		b := t.buildOfRoot(r)
		if b.unread != "" || b.narrowsReactor != "" || len(b.altFile) > 0 {
			// Which projects the build started there holds is not known:
			// its command line is not read, builds fewer projects than
			// its <modules> entries list (-pl, -rf, -N), or starts at a
			// pom it names (-f, --file), whose reactor is that pom's.
			return false
		}
		if indexed != nil && b.sig != indexed.sig {
			return false
		}
	}
	return true
}

// coordinatesWrittenAsTheyAre reports whether a pom's group, artifact and
// version, each its own or its parent element's, are written with no
// reference: they are then the same in every build context (indexRoots).
func coordinatesWrittenAsTheyAre(m *pomModel) bool {
	group, version := m.group, m.version
	if m.parent != nil {
		if group == "" {
			group = m.parent.group
		}
		if version == "" {
			version = m.parent.version
		}
	}
	return !strings.Contains(group+m.artifact+version, "${")
}
