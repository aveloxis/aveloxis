// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"strings"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A dependency on a module of the same build (0.30.4). Maven resolves an
// artifact that a project of the reactor has from that project (its
// ReactorReader, the build's workspace reader), and never asks a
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
//   - it asks for a kind of artifact the module serves from the build, in
//     every reading of the pom (stagedRow.ask, mvnReactorAsk): with its
//     <type> and <classifier> decided, no <classifier>, and a scope that
//     is decided and not system (a system dependency is read from its
//     systemPath). The scope is the one the dependency writes, or, when
//     it writes none, the one the dependencyManagement entry that manages
//     it gives it, where the reader reads that entry (valueRowsWith,
//     mvnManagedAnswer): an entry whose scope is system, or is not
//     decided, keeps the row unmarked, and so does an entry of a pom that
//     was read when what it gives is not known (only a profile whose
//     state is not known holds it, or its key or its version is written
//     with a value that is not known). The scope is the one the
//     declaring pom's own model gives: a module that inherits the
//     declaration may be given another (stagedRows), and the one row is
//     marked by the declaring pom's. The scope of an entry of a fetched
//     pom is not decided (its stored copy does not keep it:
//     mvnEffective.entryScope), so the row such an entry manages is not
//     marked. A pom that could not be obtained is not seen, and neither
//     is an imported pom that a dependency which writes its version would
//     have to ask a repository for (mvnAsk.forScope): a system scope only
//     such a pom would give does not keep the mark off (known
//     differences, docs/architecture/analysis.md). Either
//       - the plain jar (<type> not written, or jar), from a module whose
//         own <packaging> is jar (not written, or written as jar with no
//         reference; packaging is not inherited), or
//       - the pom (<type>pom</type>, a BOM import included), from a
//         module of any packaging.
//     Maven's reactor answers a request with what the module produces: a
//     jar from a pom module is not taken from the build, a test-jar or a
//     classifier is served from the module's class folders before package
//     and, from package on, only when the module builds it, and a pom
//     request is answered with the module's own pom unless it has a
//     classifier (Maven 3.10.3). Group, artifact and version alone do
//     not say that the reactor serves the request;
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
//     pom, in its maven.config). A BOM import alone is not held to -pl and
//     -rf: Maven resolves an import while it reads the poms of the build,
//     all of them, before a project list or a resume point leaves any out
//     (Maven 3.10.3: with -pl or -rf, an import of a module left out
//     builds, and one of a module that is not there fails "Non-resolvable
//     import POM", in a module left out too). Under -N it reads no
//     module's pom, so an import of a module fails. Under -f the build is
//     the named pom's: an import of a module fails where that pom's build
//     does not hold the module ("-f app2/pom.xml": "Non-resolvable import
//     POM"), and is taken from the build where it does ("-rf :app2 -f
//     pom.xml", which names the root pom itself, builds). Which of the
//     two a -f is, is not worked out here: nothing is marked under -f;
//   - the module's coordinates are the same in each of those builds: written
//     as they are (no reference in its own or its parent element's group and
//     version), or, when one rests on a property, worked out (byCoord) in a
//     build context equal to the context of each of those roots.
//
// Anything else is not marked. A build Maven refuses outright (a <module>
// naming a directory that is not there, a cycle of modules, a cycle of BOM
// imports such as a pom importing a module whose parent it is: "The
// dependencies of type=pom and with scope=import form a cycle", an empty
// <type>) is not modelled here: its modules are still marked. A build
// Maven refuses gives no answer to match.
//
// Cost: one map lookup per row (byCoordinates), and for each distinct module
// a pom's rows name, one pass over the pom's roots and one over the
// module's (inEveryReactorOf; the per-pom memo below keeps it to one per
// module). A pom whose rows each name another module therefore costs its
// rows times its roots: O(rows x roots) for a pom, summed over the poms,
// and nothing is memoised across poms. indexRoots' bounds limit the roots
// of ONE pom (mvnRootContexts); they do not bound this product, and nothing
// here counts it. It is bounded as the rest of the Maven reader is, by the
// limits on the process that reads the clone and by no count of its own
// (pom_tree.go, "What bounds the reading of a build tree"). Measured on a
// hostile shape, 200 modules that each depend on the 199 others (39,800
// rows, every one marked): the read with the mark takes 1.4 times the read
// without it under one aggregator (0.11 s to 0.16 s), 1.3 to 1.5 times
// under 16 (0.46 s to 0.64 s), and 1.2 to 1.5 times under 256 (5 to 6.3 s
// without, 7.5 to 9.4 s with).

// markReactorModules sets ReactorVersion on each row of the pom at path that
// names a module of its own build (reactorModule). A pom the tree could not
// read, read by its text alone, has no build to look in.
//
// asks is readStaged's, one per row: a row whose entry asks for a kind the
// module does not serve, or a slice that does not cover the rows, marks
// nothing.
func (t *pomTree) markReactorModules(path string, deps []model.LibyearDep, asks []mvnReactorAsk) []model.LibyearDep {
	if t.model(path) == nil || len(asks) != len(deps) {
		return deps
	}
	// By module path, and by whether the row is a BOM import (which a
	// project list does not keep from the build): whether the module is in
	// the reactor of every build of this pom, with the same coordinates.
	// The same for every such row of the pom that names it.
	inReactor := map[mvnReactorMemo]bool{}
	for i := range deps {
		if t.reactorModule(path, deps[i], asks[i], inReactor) {
			deps[i].ReactorVersion = deps[i].Version
		}
	}
	return deps
}

// reactorModule reports whether dep, a row of the pom at path that asks the
// reactor for ask, names a module of the pom's own build at that module's
// version, by the rules above.
//
// The row's version is decided when it is there: the stages give no row a
// version and a reason together (a withheld version is taken away), and
// pomNoReferenceStored has taken away every version still holding a
// reference. byCoordinates refuses an empty part and a reference in any
// part. model.LibyearDep.BuiltByTheRepository checks the version and the
// reason again where the mark is used.
func (t *pomTree) reactorModule(path string, dep model.LibyearDep, ask mvnReactorAsk, inReactor map[mvnReactorMemo]bool) bool {
	group, artifact, ok := strings.Cut(dep.Name, ":")
	if !ok {
		return false
	}
	module, _ := t.byCoordinates(group, artifact, dep.Version, path, "")
	if module == nil || !ask.servedBy(module) {
		return false
	}
	pomPath, modulePath := filepath.Clean(path), filepath.Clean(module.path)
	if modulePath == pomPath {
		// A pom that depends on itself: Maven refuses the build (a cycle).
		return false
	}
	memo := mvnReactorMemo{module: modulePath, bomImport: dep.BOMImport}
	if answer, done := inReactor[memo]; done {
		return answer
	}
	answer := t.inEveryReactorOf(pomPath, module, dep.BOMImport)
	inReactor[memo] = answer
	return answer
}

// mvnReactorMemo names one answer of inEveryReactorOf for the rows of a
// pom: the module asked about, and whether the row is a BOM import.
type mvnReactorMemo struct {
	module    string
	bomImport bool
}

// mvnReactorAsk is what a row asks the reactor for, as far as the mark goes
// (0.30.4): one bit per kind, each row a reading names given one
// (mvnAskOf), and the readings of a pom several builds read joined by OR
// where they give one row (mvnRootsFold). The reactor serves the plain jar
// from a module packaged as a jar and the pom from a module of any
// packaging (the rules above); every other request, and a kind or scope
// that is not decided, is mvnAskOther. The zero value, no request, is never
// served.
type mvnReactorAsk uint8

const (
	mvnAskJar mvnReactorAsk = 1 << iota
	mvnAskPom
	mvnAskOther
)

// mvnAskOf is the request of a row whose kind (pomKindOf: the <type> and
// <classifier> as Maven reads them, interpolated and trimmed) and scope are
// given. "POM" is not "pom" to Maven ("Could not resolve dependencies ...
// g:lib:POM:1.0"), and the compare is exact here too.
func mvnAskOf(kind pomDepKind, kindDecided, scopeDecided bool, scope string) mvnReactorAsk {
	if !kindDecided || !scopeDecided || mvnTrim(scope) == "system" {
		return mvnAskOther
	}
	switch kind {
	case pomDepKind{}:
		return mvnAskJar
	case pomDepKind{typ: "pom"}:
		return mvnAskPom
	}
	return mvnAskOther
}

// servedBy reports whether the module serves every request of a: at least
// one request (the zero value is never served), none for another kind, and
// the plain jar only from a module that produces one. Each build Maven runs takes the row from the reactor
// then: a row one build asks the jar of a jar module for, and another its
// pom, is taken from the build in both.
func (a mvnReactorAsk) servedBy(module *pomModel) bool {
	if a == 0 || a&mvnAskOther != 0 {
		return false
	}
	return a&mvnAskJar == 0 || producesAPlainJar(module)
}

// producesAPlainJar reports whether the module's main artifact is a jar: its
// own <packaging> (never inherited) is not written, which is jar, or is
// written as jar. A packaging written with a reference is not decided here.
func producesAPlainJar(module *pomModel) bool {
	packaging, written := module.fields["packaging"]
	return !written || packaging == "jar"
}

// inEveryReactorOf reports whether the module is built, with the same
// coordinates, by every build the pom at pomPath is read in. bomImport: the
// row is a BOM import, which needs the module's pom read by the build and
// not the module built by it (the rule above).
func (t *pomTree) inEveryReactorOf(pomPath string, module *pomModel, bomImport bool) bool {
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
		// A project list or a resume point leaves projects out of a build
		// whose poms were all read, so an import still finds the module;
		// -N reads no module's pom.
		narrowed := b.narrowsReactor != "" && (!bomImport || b.nonRecursive)
		if b.unread != "" || narrowed || len(b.altFile) > 0 {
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
