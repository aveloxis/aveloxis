// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

// The Gradle reader in Gradle's own evaluation order (summary/76; the plan,
// summary/reader-corpus/gradle/gr1-plan.md). Stages A to E:
//
//	A  build discovery: the build a build file belongs to is found as Gradle
//	   finds it (BuildLayoutFactory.findLayoutRecursively: the nearest
//	   directory upward holding a settings file; a buildSrc directory is a
//	   build of its own, isBuildSrc; no settings file: the start directory
//	   with an empty one, getLayoutWithDefaultSettingsFile, measured with
//	   Gradle 9.9.1);
//	B  the build root's gradle.properties (javaPropertiesLoad);
//	C  the settings file, evaluated in one pass (gradleSettings): the
//	   project tree as DefaultSettings.include builds it;
//	D  each project's properties (DefaultGradlePropertiesController:
//	   root, then the project's own directory);
//	E  every project in Gradle's configuration order (ProjectOrderingUtil:
//	   depth, then path, case-insensitively), each script in Gradle's two
//	   phases (buildscript {} and plugins {} first, then the body top to
//	   bottom), cross-project blocks run on their targets where they are
//	   written, apply from run where it is written, afterEvaluate after the
//	   script; every name looked up as ExtensibleDynamicObject does at that
//	   point (gEval.lookupOn).
//
// What cannot be evaluated is a value too: gVal.known false. A statement the
// evaluator cannot evaluate makes unknown the names it could set, for the
// projects it applies to, from that point (poison, wild).

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strings"
	"unicode"
	"unicode/utf16"

	"github.com/aveloxis/aveloxis/internal/model"
)

// gVal is one value: a string, or unknown (known false: the build sets it to
// something the reader cannot work out).
type gVal struct {
	s     string
	known bool
	// isMap: the name holds a map (ext.x = [k: ..]); entry: the value is an
	// entry of one (x.k), which is no property of the project named x.k.
	isMap, entry bool
	// isBool: a Boolean (true, false, a comparison), not a String: Groovy
	// truth differs (castToBoolean).
	isBool bool
	// noCoord: the name holds the repository's own project or files
	// (project(..), files(..), fileTree(..)): its value is not known, and
	// it is no external coordinate (whole-chunk review round 6, G6-1).
	// isList: the name holds a Groovy list ([..]; isMap too, as before),
	// s its length; its elements are not read (evValueUnread).
	noCoord, isList bool
	// alias: a local holding the project ("project"), the root project
	// ("root") or an extra-properties object ("ext", "rootext"): def p =
	// project; p.version = ..  writes the project's version.
	alias string
}

// gPluginVersion is a plugin's version as the settings give it.
type gPluginVersion struct {
	v     string
	known bool
}

// gProject is one project of a build (DefaultProjectDescriptor and the
// project's own state as the evaluation goes).
type gProject struct {
	path, name, dir string
	buildFileName   string // set by settings; "" = the default names
	// name316: the name the decided project(':x').buildFileName
	// assignments gave, the one form 0.29.316 read (its model);
	// unoffered: settings the reader does not trust named a custom file, so
	// it runs as the project's script but is not offered as a manifest
	// (dropUntrustedNames).
	name316   string
	unoffered bool
	// nameUndecided: a project(':x').buildFileName assignment named this
	// project with a value the reader could not decide (not a known value
	// under an undecided condition; dropUntrustedNames).
	nameUndecided bool
	// name316At: the token position after the statement that gave name316
	// (dropUntrustedNames: a later name write may override it).
	name316At int
	buildFile string // resolved, absolute; "" when none exists
	parent    *gProject
	children  []*gProject
	depth     int
	// pluginIDs are the plugin ids this project's own plugins {} block asks
	// for, applied or not (0.29.317); hasClasspath: its build file's
	// buildscript declares a classpath dependency. A descendant's plugins {}
	// entry with no version is then the ancestor's plugin: Gradle declares
	// no marker for it (gPluginRow).
	pluginIDs    map[string]bool
	hasClasspath bool
	// logicPluginAsked: the project's plugins {} block asked for a plugin
	// of the build's own logic (markLogicPlugin; whole-branch review round
	// 1, C-2): a versionless entry below it has its settings version
	// withheld, as under a classpath above.
	logicPluginAsked bool
	// renamed: the settings renamed the project (name =, setName, a loop
	// renaming the children): it keeps its build file's name, but a loop
	// over the children naming files by ${p.name} does not name it
	// (childrenBuildFileName; review of 0.29.317, rounds 3 and 4).
	renamed bool

	// props are the project-scoped gradle properties: the root's, then the
	// project directory's (ProjectScopedGradleProperties.loadNewState).
	props map[string]string
	// bean are the project's own properties of the five names
	// ProjectPropertySettingBuildLoader.assignSelectedPropertiesDirectly
	// takes from gradle.properties, and what the scripts set on them.
	bean map[string]gVal
	// ext is the extra properties' storage; wild: a statement that could
	// have set ANY name ran on this project (then a name not in ext is
	// unknown, not looked for further).
	ext  map[string]gVal
	wild bool
	// locking: dependencyLocking seen for the project (stage H, later).
	evaluated, evaluating bool
	after                 []gDeferred
	// Lock state (stage H, gradle_lock.go), as the statements left it in
	// the order they ran: lockDefault what every configuration was last
	// set to (1 activated, -1 deactivated: lockAllConfigurations,
	// unlockAllConfigurations, configurations.all { .. }), lockConf a
	// configuration set one by one since; lockMode "" (DEFAULT),
	// "LENIENT", "STRICT" or "?" (not read); lockFile the moved lock file
	// (lockFileUnknown: moved where the reader cannot work out);
	// lockIgnored the ignoredDependencies patterns (lockIgnoredBad: one
	// Gradle refuses); lockUnknown: a statement that could change any of
	// them was not evaluated.
	lockDefault     int8
	lockConf        map[string]bool
	lockMode        string
	lockFile        string
	lockFileUnknown bool
	lockIgnored     []string
	lockIgnoredBad  bool
	lockUnknown     bool
	// multi: names the project's ext was given more than one value
	// (springProperty).
	multi map[string]bool
	idx   int // place in Gradle's order
	// dirUnknown: the settings move it somewhere the reader cannot work out.
	dirUnknown bool
	// beanOpen: a plugin that is not Gradle's own was applied: what it sets
	// on the project's own properties (version, group) is not known.
	beanOpen bool
	segs     []string
}

// gDeferred is a closure run later: afterEvaluate.
type gDeferred struct {
	file     string
	lo, hi   int
	locals   *gLocals
	manifest string
	poison   bool
	onlyRoot bool // gradle.rootProject { }: the root project alone
	// notProject: the closure's parameter (and its it) is not the project
	// it runs for: gradle.projectsLoaded { g -> } is given the Gradle
	// object (whole-chunk review round 6, G6-I8: it was read as the
	// project, and g.ext.v = .. set the project's v).
	notProject bool
	// cut: the declarations' sequence number when the closure was read
	// (gLocals.cut); 0: none (a settings hook sees no script's locals).
	cut int
	// later, configured: it was read inside a closure Gradle runs later
	// (gEvalCtx.later, configured), which its run keeps.
	later, configured bool
}

// gLocals are a script's local variables (def, val, var), visible in its
// closures and nowhere else. A local declared inside a block (an if's, a
// closure's) is the block's: level is the depth of blocks (evWalk's) its
// scope was opened at, and the scope is left when that block closes
// (whole-chunk review round 2, G2-3: a def in an earlier block hid a
// catalogue after it).
//
// A closure Gradle runs later (afterEvaluate) sees the locals declared
// before it, not the ones declared after it in the same blocks (round 3,
// G3-F6). Every declaration is stamped with the build's next sequence
// number (gEval.declSeq), and the closure keeps the scopes themselves and
// the number reached when it was read (gDeferred.cut): the scope its run
// opens carries the cut, and past it a name stamped at or after the cut is
// not seen, while the values are shared (an assignment made later is seen,
// as Groovy's closure sees it). The closure costs one number, whatever the
// depth of its scopes (whole-chunk review round 4, G4-2: a copy of every
// scope per afterEvaluate held 10 GB for 12,000 of them under 12,000
// nested blocks).
type gLocals struct {
	m      map[string]gVal
	parent *gLocals
	level  int
	// at is each name's stamp (declare): the build's sequence number when
	// it was first declared in this scope.
	at map[string]int
	// cut > 0: the scope a deferred run opened; in the scopes past it a
	// name stamped at or after cut was declared after the closure was read.
	cut int
}

// gManifest is what the evaluation gives one build file (the manifest the
// rows are stored under): the declarations made by its own statements (and
// by the scripts it applies), for whichever project they ran on.
type gManifest struct {
	decls   []gradleDecl
	site    []string
	bySite  map[string]int
	repos   []gradleRepo
	boms    []gradleDecl
	managed []gradleDecl
	plugins map[string]string
	// repoTarget runs beside repos: the project each was declared for.
	repoTarget []string
}

// declare gives the local name the value v in the innermost block open
// where it is declared: a scope for that block is opened at its first
// local.
func (ev *gEvalCtx) declare(name string, v gVal) {
	if ev.locals.level != ev.level || ev.locals.m == nil {
		ev.locals = &gLocals{m: map[string]gVal{}, parent: ev.locals, level: ev.level}
	}
	l := ev.locals
	if _, ok := l.m[name]; !ok {
		if l.at == nil {
			l.at = map[string]int{}
		}
		ev.e.declSeq++
		l.at[name] = ev.e.declSeq
	}
	ev.e.setLocal(l, name, v)
}

// findLocal is the locals' find, each scope it looks in charged to the
// work bound (nested blocks each with a local are a chain as long as the
// nesting). Past a deferred run's scope (cut), a name declared after the
// closure was read is not seen, and the look goes on outward. A name no
// scope of the evaluation has ever held (gEval.localNames) is in none, and
// is answered at once (CI on 0.29.314: every mapOf( left open in 125,000
// nested blocks walked all of them, 113 million steps; 0.29.315).
func (ev *gEvalCtx) findLocal(name string) (gVal, bool, *gLocals) {
	if !ev.e.localNames[name] {
		ev.e.charge(1)
		return gVal{}, false, nil
	}
	limit := 0 // > 0: names stamped at or after it are not seen
	for l := ev.locals; l != nil; l = l.parent {
		ev.e.charge(1)
		if v, ok := l.m[name]; ok {
			if k, declared := l.at[name]; !(limit > 0 && declared && k >= limit) {
				return v, true, l
			}
		}
		if l.cut > 0 && (limit == 0 || l.cut < limit) {
			limit = l.cut
		}
	}
	return gVal{}, false, nil
}

// inLater: what is read now runs inside a closure Gradle runs later
// (gradleDeferredBlock), or in a block run from one; inConfigured: inside
// one that runs once every project is configured (gradleConfiguredBlock).
func (ev *gEvalCtx) inLater() bool      { return ev.later || ev.deferred > 0 }
func (ev *gEvalCtx) inConfigured() bool { return ev.configured || ev.afterConf > 0 }

// leaveBlocks closes the scopes of the blocks deeper than level (evWalk's
// pop).
func (ev *gEvalCtx) leaveBlocks(level int) {
	ev.level = level
	for ev.locals != nil && ev.locals.level > level {
		ev.locals = ev.locals.parent
	}
}

// gEval is one build: its settings, projects and rows.
type gEval struct {
	t         *gradleTree
	root      string
	rootProps map[string]string
	projects  map[string]*gProject
	order     []*gProject
	byFile    map[string]*gProject // by the build file's path, or its identity (gradleFileID) through a link
	// unknownUnder are directories under which a directory's project
	// status is not known (an include the settings evaluation could not
	// evaluate), a set: status walks a file's ancestors, O(depth) (review
	// of 0.29.317, round 23, R23-2: a list compared for every file 0.29.317
	// asks about cost files x directories); unknownAll: every directory's.
	unknownUnder map[string]bool
	unknownAll   bool
	// pmPlugins are the versions the settings' pluginManagement { plugins
	// { } } gives plugin ids (0.29.317): a project's plugins {} entry with
	// no version takes its version from there, and only an id listed here
	// gives a versionless row (pluginGivesRow). known false: a version the
	// reader did not read. (An unread statement in the block no longer
	// marks anything: it gives no row, review of 0.29.317 round 29, R29-2;
	// the flag it set was removed in round 30, R30-2.)
	pmPlugins map[string]gPluginVersion
	// includeUnread: an included build whose directory the reader could
	// not work out or list (includedBuildLogic): which plugins it defines
	// is unknown, so a versionless plugins {} entry whose version is not
	// known either gives no row (pluginRow; 0.29.318, summary/43 section
	// 8.6).
	includeUnread bool
	// includeNested: an included build whose settings may hold a project
	// deeper than includedBuildLogic looks for script plugins
	// (gradleIncludesNested): a plugin a versionless entry asks for may be
	// one of its, so pluginManagement's version is withheld
	// (pluginSettingsVersion; round 7, Z-4).
	includeNested bool
	// pmOverrides: the settings mention a plugin resolution strategy, or
	// apply a script that may hold one: a version written in a build file
	// may be overridden (gradleSettingsOverridePlugins).
	pmOverrides bool
	// alone: one build file read on its own, with no build around it
	// (readGradleBuild): its project, ancestors and catalogues are not
	// known.
	alone bool
	// logicKnown, logicClasspath: buildLogicClasspath's answer, once.
	logicKnown, logicClasspath bool
	// settingsPluginIDs: the settings' own plugins {} ids; settingsClasspath:
	// the settings' buildscript declares a classpath dependency. Both are on
	// every project's classpath (review of 0.29.317, round 5, R5-3).
	settingsPluginIDs map[string]bool
	settingsClasspath bool
	gext              map[string]gVal
	gextWild          bool
	hooks             []gDeferred
	staticVars        map[string]string // buildSrc constants and catalogue versions
	libs              *gradleLibs       // catalogue accessors
	catalogues        map[string]bool   // the catalogues' names (libs), whose versions are in staticVars
	// imported: the catalogues Gradle imports (libs.versions.toml, the
	// ones the settings create), each an extension of every project; the
	// others in catalogues are read by a known difference (loadStatic).
	imported map[string]bool
	// catUnread: the catalogues Gradle imports that this reader did not
	// read (a settings block it does not read, or a name it holds that is
	// not Gradle's), by name, with the settings file that makes each;
	// catUnreadBy: the build files that name one, which are not read
	// (evCatalogueUnread). defaultCatalogue is gradle/libs.versions.toml,
	// read (the catalogue defaultLibrariesExtensionName renames).
	catUnread   map[string]string
	catUnreadBy map[string]string
	// catWhy: why each of catUnread is not read; catUnreadWhy: why each
	// of catUnreadBy is not (one of errGradleCatalogueUnread's; whole-chunk
	// review round 6, R6-D5).
	catWhy           map[string]error
	catUnreadWhy     map[string]error
	defaultCatalogue string
	defaultRead      bool
	// defaultUnknown: the settings give the default catalogue a name the
	// reader cannot read (applyDefaultName), with the settings file that
	// does: any name of a catalogue's form may be it (catalogueMaybe).
	defaultUnknown string
	// maybeDefault: the catalogues the settings create, read, that may be
	// the default one when its name is not known (addCreated): a name only
	// the default file has is theirs if so.
	maybeDefault map[string]bool
	// defaultEntries: the default file's entries (defaultEntry), once.
	defaultEntries map[string]bool
	// held: the build files not read because what a catalogue's name in
	// them names is not known (evHold): the error each is answered with,
	// errGradleCatalogueLate or errGradleCatalogueUnresolved (whole-chunk
	// review round 4, G4-1, G4-5).
	held map[string]error
	// localNames: every name a local scope of this evaluation has held
	// (setLocal); a name not in it is in no scope (findLocal).
	localNames map[string]bool
	// declSeq numbers the locals' declarations (gLocals.at, gDeferred.cut).
	declSeq int
	scripts map[string]string
	// scriptBuildSrc: the ids of scripts the build's own buildSrc listing
	// gave (findScriptPlugins), a field and not a path prefix (round 3,
	// K-2: an included build at buildSrc/conv was taken for buildSrc's).
	scriptBuildSrc map[string]bool
	buildLogic     bool
	toks           map[string]*gradleIndex
	locks          map[string]GradleLockState
	mOrder         []string     // the manifests in the order they were first read
	settingsRepo   []gradleRepo // the settings file's repositories
	braces         map[string][]int32
	// suspect are the names a write the evaluator does not model may set
	// (gradle_writes.go): unknown from the moment the file that holds the
	// write is read. suspectAll: too many to hold.
	suspect    map[string]bool
	suspectAll bool
	// settingsFile is the settings file's path; settingsWrites and
	// settingsWritesAll its own scan's answer (index), kept apart from the
	// build's: a settings value one of them may change makes a custom
	// build-file name untrusted (gSettingsEval.valuesMayChange).
	settingsFile      string
	settingsWrites    map[string]bool
	settingsWritesAll bool
	// untrustedNamed: the files 0.29.316's own custom build-file names
	// (name316, other than build.gradle, build.gradle.kts) named in settings
	// found untrusted (dropUntrustedNames). 0.29.316's answer offers none of
	// them; each is claimed as a failed manifest, so the rows an earlier
	// collection stored for it are kept, not deleted as fixed (whole-branch
	// review of 0.29.315 to 0.29.321, round 3, L-1; only 0.29.316's names
	// since round 4 of the review of 0.29.315 to 0.29.322, Q-1).
	untrustedNamed map[string]bool
	// lockRefs are the tokens of each file that name the lock state's DSL
	// (review 47, I2); lockDone the ones the evaluator read. A reference
	// left unread makes every project's lock state unknown.
	// listed and included are the script-plugin directories and the
	// included builds already read (by resolved path).
	listed, included map[string]bool
	legacy           map[string]gLegacyLock
	lockRefs         map[string][]int
	lockDone         map[string]map[int]bool
	manifests        map[string]*gManifest
	mark0            int
	work, limit      int
	entries          int
	over             bool
	unread           string
	broken           error
	// placed: the projects' build files are in byFile (run got past the
	// settings): status can say a file is no project's. Before it, a
	// build that failed answers nothing about any file (failsUnplaced).
	placed bool
}

// gradleEvalWorkMax bounds the tokens walked (and the lookups made) in one
// build: a block over N projects walks its body N times, as Gradle runs it.
// Derived from the child's CPU limit (plan section 7): a quarter of 180 s is
// 45 s; the slowest path measured walks 26 million tokens a second (a
// settings loop whose body is one long include, 4e8 in 15.3 s,
// TestTheGradleEvaluatorStaysInsideTheChildsLimits), so 45 s is 1.2e9; the
// bound is a third of that, for a slower machine than the one measured.
// It bounds memory too where a charge counts bytes kept: the children
// loop's names (children x name length, review of 0.29.317, rounds 21 and
// 22) stay under about 4e8 bytes per build, below the child's default
// 2 GiB (several builds in one walk are not bounded together: summary/43
// section 8).
const gradleEvalWorkMax = 400_000_000

// gradleEvalWorkLimit is the bound in force (a test lowers it).
var gradleEvalWorkLimit = gradleEvalWorkMax

// gradleEvalEntriesMax bounds the names the projects of one build hold in
// all: a quarter of the child's 2048 MiB at 300 bytes a name (measured: 137
// to 169 bytes of heap a name in use, the map entry, its key and the value
// header, TestTheGradleEvaluatorStaysInsideTheChildsLimits; values are
// shared, not copied). About 1.8 million: an honest build of 3,000 projects
// with 200 names each holds 600,000.
const gradleEvalEntriesMax = (2048 << 20) / 4 / 300

// gradlePathMax is Linux's PATH_MAX: no project directory is longer.
const gradlePathMax = 4096

// errGradleBuildTooCostly: the build asks more evaluation than one reading
// may do (gradleEvalWorkMax); nothing is taken from it.
var errGradleBuildTooCostly = errors.New("the Gradle build asks more evaluation than one reading does (gradleEvalWorkMax); nothing was taken from it")

// errGradleNameUntrusted: the build's settings name the file as a
// project's build file, by a custom name given in settings the reader does
// not trust (a value they may change later, a form of a name or directory
// it does not follow, an apply or a return); the file is not read
// (dropUntrustedNames).
var errGradleNameUntrusted = errors.New("the build's settings name this file as a project's build file in a way this reader does not follow (a value the settings may change later, a setter, an apply); nothing was taken from it")

// gradleBuildRoot is stage A for the directory of a build file.
func (t *gradleTree) gradleBuildRoot(dir string) string {
	for d := filepath.Clean(dir); t.within(d); d = filepath.Dir(d) {
		if t.gradleIsBuildRoot(d) {
			return d
		}
		if d == t.root {
			break
		}
	}
	return filepath.Clean(dir)
}

// gradleIsBuildRoot: a directory with a settings file (a link to one
// inside the clone is one: Gradle's File.isFile follows it, review 47),
// or a buildSrc.
func (t *gradleTree) gradleIsBuildRoot(d string) bool {
	// Kept per directory (review of 0.29.317, F3): the walk asks it for the
	// ancestors of every unclaimed .gradle file, and three file-system
	// questions per ancestor per file spent the walk's outside bound.
	if r, ok := t.isRoot[d]; ok {
		return r
	}
	r := filepath.Base(d) == "buildSrc"
	for _, name := range []string{"settings.gradle", "settings.gradle.kts", "settings.gradle.dcl"} {
		if r {
			break
		}
		if _, ok := t.gradleFile(filepath.Join(d, name)); ok {
			r = true
		}
	}
	if t.isRoot == nil {
		t.isRoot = map[string]bool{}
	}
	t.isRoot[d] = r
	return r
}

// evalFor is the evaluated build a build file belongs to: the OUTERMOST
// build whose settings make it a project's build file (the build started at
// the repository's root, as the Maven reader answers for the root-started
// build: a directory with a settings file of its own that an outer build
// includes is read as that build's project), else the build stage A finds
// for it.
func (t *gradleTree) evalFor(path string) *gEval {
	path = filepath.Clean(path)
	var roots []string
	for d := filepath.Dir(path); t.within(d); d = filepath.Dir(d) {
		if t.gradleIsBuildRoot(d) {
			roots = append(roots, d)
		}
		if d == t.root {
			break
		}
	}
	for k := len(roots) - 1; k >= 1; k-- {
		e := t.evalAt(roots[k])
		if p, _ := e.status(path); p != nil {
			return e
		}
		// An outer build whose settings could include this directory and
		// were not evaluated: which build the file is in is not known, and
		// the inner build's answer is not taken for it (plan D3).
		if _, why := e.status(path); why == model.VersionReasonValueNotRead {
			return e
		}
	}
	return t.evalAt(t.gradleBuildRoot(filepath.Dir(path)))
}

// evalAt is the build rooted at root, evaluated once.
func (t *gradleTree) evalAt(root string) *gEval {
	if t.evals == nil {
		t.evals = map[string]*gEval{}
	}
	if e, ok := t.evals[root]; ok {
		return e
	}
	e := newGEval(t, root)
	t.evals[root] = e
	// The resolver's calls count against this evaluation's work bound
	// (review 52, F3).
	t.fs.charge = e.charge
	defer func() { t.fs.charge = nil }()
	func() {
		// A reader defect must not end the reading of the whole repository
		// (review 46, H1): the build is reported not read, and the defect
		// logged. The fuzz target keeps the defects out.
		defer func() {
			if r := recover(); r != nil {
				e.broken = fmt.Errorf("the Gradle reader failed on this build: %v", r)
				if t.logger != nil {
					t.logger.Error("the Gradle reader failed on a build; nothing is taken from it", "build", root, "panic", fmt.Sprint(r))
				}
			}
		}()
		e.run()
		if e.lockUnread() {
			// A reference to the lock state's DSL the evaluator did not
			// read (code it does not run, a shape it does not know): any
			// project's lock state may be anything (review 47, I2).
			for _, p := range e.order {
				p.lockUnknown = true
			}
		}
	}()
	return e
}

// newGEval is an evaluation of the build at root, nothing read yet.
func newGEval(t *gradleTree, root string) *gEval {
	return &gEval{t: t, root: root, projects: map[string]*gProject{}, byFile: map[string]*gProject{}, gext: map[string]gVal{},
		toks: map[string]*gradleIndex{}, locks: map[string]GradleLockState{}, braces: map[string][]int32{}, manifests: map[string]*gManifest{},
		scripts: map[string]string{}, limit: gradleEvalWorkLimit, suspect: map[string]bool{}, lockRefs: map[string][]int{},
		lockDone: map[string]map[int]bool{}}
}

// setLocal is the one writer of a scope's names: it puts name into l and
// records it in gEval.localNames, which findLocal trusts to answer at once
// for a name no scope holds. A write that bypassed it made findLocal miss a
// map's entry (def v = [:]; v.kx = ..) and read the project's value
// instead: the review of 0.29.315, F1 (TestEveryWriteIntoAScopeGoesThroughSetLocal
// pins that no other write exists).
func (e *gEval) setLocal(l *gLocals, name string, v gVal) {
	if e.localNames == nil {
		e.localNames = map[string]bool{}
	}
	e.localNames[name] = true
	l.m[name] = v
}

func (e *gEval) charge(n int) bool {
	e.work += n
	if e.work > e.limit {
		e.over = true
	}
	return !e.over
}

func (e *gEval) index(path, content string) *gradleIndex {
	if x, ok := e.toks[path]; ok {
		return x
	}
	x := newGradleIndex(gradleTokens(content, gradleLangOf(path)))
	e.toks[path] = x
	if strings.HasSuffix(path, ".gradle") || strings.HasSuffix(path, ".gradle.kts") {
		names, all, steps := gradleUnmodelledWrites(content, strings.HasSuffix(path, ".kts"))
		e.charge(len(x.toks) + steps)
		if path == e.settingsFile {
			e.settingsWrites, e.settingsWritesAll = names, all
		}
		if all {
			e.suspectAll = true
		}
		for name := range names {
			if len(e.suspect) >= gradleSuspectMax {
				e.suspectAll = true
				break
			}
			e.suspect[name] = true
		}
		for i, t := range x.toks {
			if t.kind == 'i' && gradleNamesLockState(t.text) {
				e.lockRefs[path] = append(e.lockRefs[path], i)
			}
		}
	}
	// Each opening brace's partner, once per file: finding a block's end
	// by counting from its brace was the square of the file for braces
	// nested or repeated (TestNoRepeatedUnitIsReadInSuperLinearTime).
	partner := make([]int32, len(x.toks))
	var open []int32
	for i, t := range x.toks {
		partner[i] = -1
		if t.kind != 'p' {
			continue
		}
		switch t.text {
		case "{":
			open = append(open, int32(i))
		case "}":
			if len(open) > 0 {
				partner[open[len(open)-1]] = int32(i)
				open = open[:len(open)-1]
			}
		}
	}
	e.braces[path] = partner
	return x
}

// gradleSuspectMax bounds the names the scan of writes holds: past it,
// every name is taken to be written (a build file has far fewer names than
// this; the bound keeps a hostile one from holding more than the scan's
// own tokens).
const gradleSuspectMax = 1 << 16

// suspectName: a name a write the evaluator does not model may have set
// (any part of a dotted name, an entry's map or key).
func (e *gEval) suspectName(name string) bool {
	if e.suspectAll {
		return true
	}
	if len(e.suspect) == 0 {
		return false
	}
	for _, part := range strings.FieldsFunc(name, func(r rune) bool { return r == '.' || r == '\x01' || r == '[' || r == ']' || r == '\'' || r == '"' }) {
		if e.suspect[part] {
			return true
		}
	}
	return false
}

// gradleLockWords are the names of the lock state's DSL
// (DependencyLockingHandler, ResolutionStrategy).
var gradleLockWords = []string{"activateDependencyLocking", "deactivateDependencyLocking", "dependencyLocking", "lockAllConfigurations",
	"unlockAllConfigurations", "ignoredDependencies", "lockFile", "lockMode"}

// gradleNamesLockState: an identifier (dotted) names one of them.
func gradleNamesLockState(text string) bool {
	for _, part := range strings.Split(text, ".") {
		for _, w := range gradleLockWords {
			if part == w {
				return true
			}
		}
	}
	return false
}

// lockRead marks the lock references of path in [lo, hi) as read.
func (e *gEval) lockRead(path string, lo, hi int) {
	refs := e.lockRefs[path]
	k := sort.SearchInts(refs, lo)
	for ; k < len(refs) && refs[k] < hi; k++ {
		if e.lockDone[path] == nil {
			e.lockDone[path] = map[int]bool{}
		}
		e.lockDone[path][refs[k]] = true
	}
}

// lockRefAt: a lock reference of path lies in [lo, hi).
func (e *gEval) lockRefAt(path string, lo, hi int) bool {
	refs := e.lockRefs[path]
	k := sort.SearchInts(refs, lo)
	return k < len(refs) && refs[k] < hi
}

// lockUnread: a lock reference of a file read was not read by the
// evaluator (it was in code the evaluator does not run, or in a shape it
// does not know).
func (e *gEval) lockUnread() bool {
	for path, refs := range e.lockRefs {
		for _, r := range refs {
			if !e.lockDone[path][r] {
				return true
			}
		}
	}
	return false
}

// blockEnd is the index after the block whose opening brace is at i of the
// file (gradleSkipBlock's answer, from the partner table).
func (e *gEval) blockEnd(path string, i int) int {
	p := e.braces[path]
	if i < len(p) && p[i] >= 0 {
		return int(p[i]) + 1
	}
	if x, ok := e.toks[path]; ok {
		return len(x.toks)
	}
	return i + 1
}

// run is stages B to E.
func (e *gEval) run() {
	e.mark0 = len(e.t.unreadParts)
	defer func() {
		if e.unread == "" && len(e.t.unreadParts) > e.mark0 {
			e.unread = e.t.unreadParts[e.mark0]
		}
	}()
	if content, ok := e.readRaw(filepath.Join(e.root, "gradle.properties")); ok {
		props, err := javaPropertiesLoad(content)
		if err != nil {
			e.broken = err
			return
		}
		e.rootProps = props
	}
	e.loadStatic()
	e.findScriptPlugins(filepath.Join(e.root, "buildSrc"), true)
	root := &gProject{path: ":", name: filepath.Base(e.root), dir: e.root}
	e.projects[":"] = root
	e.settings(root)
	if e.broken != nil || e.over {
		return
	}
	// The project order and each project's files and properties.
	for _, p := range e.projects {
		e.order = append(e.order, p)
	}
	sort.SliceStable(e.order, func(i, j int) bool { return gradleProjectLess(e.order[i], e.order[j]) })
	for k, p := range e.order {
		p.idx = k
		p.buildFile = ""
		if !p.dirUnknown {
			p.buildFile = gradleProjectBuildFile(e.t, p)
		}
	}
	for _, p := range e.order {
		if p.buildFile == "" {
			continue
		}
		// A project's build file by its path; by the file's identity only
		// where the path goes through a symbolic link (a project directory
		// that is a link inside the clone, or a projectDir moved onto one,
		// is the project of the file the link leads to: review 47, M-3;
		// two projects whose build files are one file through a link give
		// it to the first in Gradle's order). The identity is os.SameFile
		// of what the clone's root says the file is (gradleFileID): a read
		// through up to 16 links has one, as the read has its file (review
		// 54, F1: a path with every link followed had none past 8). A hard
		// link is another path, so another file, as Gradle takes it (review
		// 52, F2), except when one of the two is reached through a symbolic
		// link: then the two share the identity (a known difference, review
		// 53 H08-H10; git never checks out hard links).
		key := filepath.Clean(p.buildFile)
		if e.t.gradleViaLink(p.buildFile) {
			key = e.t.gradleFileID(p.buildFile)
		}
		if key != "" {
			if _, taken := e.byFile[key]; !taken {
				e.byFile[key] = p
			}
		}
	}
	e.placed = true
	for _, p := range e.order {
		p.props = e.rootProps
		if p.dir != e.root {
			if content, ok := e.readRaw(filepath.Join(p.dir, "gradle.properties")); ok {
				own, err := javaPropertiesLoad(content)
				if err != nil {
					e.broken = err
					return
				}
				merged := make(map[string]string, len(e.rootProps)+len(own))
				for k, v := range e.rootProps {
					merged[k] = v
				}
				for k, v := range own {
					merged[k] = v
				}
				p.props = merged
			}
		}
		p.bean = map[string]gVal{}
		p.ext = map[string]gVal{}
		for _, n := range []string{"version", "group", "status", "description"} {
			if v, ok := p.props[n]; ok {
				p.bean[n] = gVal{s: v, known: true}
			}
		}
	}
	// Settings hooks (gradle.allprojects {} and the like) run on each
	// project before any build script.
	for _, h := range e.hooks {
		for _, p := range e.order {
			if h.onlyRoot && p.path != ":" {
				continue
			}
			e.runRange(h, p) // a hook's manifest is none ("")
		}
	}
	for _, p := range e.order {
		if e.over || e.broken != nil {
			return
		}
		e.evaluate(p)
	}
}

// gradleProjectLess is ProjectOrderingUtil.compare within one build: depth,
// then the path segment by segment, case-insensitively (Path.compareTo with
// GUtil.caseInsensitive()), a shorter path first when one is a prefix.
func gradleProjectLess(a, b *gProject) bool {
	if a.depth != b.depth {
		return a.depth < b.depth
	}
	as, bs := a.segments(), b.segments()
	for i := 0; i < len(as) && i < len(bs); i++ {
		if c := gradleCaseInsensitive(as[i], bs[i]); c != 0 {
			return c < 0
		}
	}
	return len(as) < len(bs)
}

// segments are the project path's elements, worked out once.
func (p *gProject) segments() []string {
	if p.segs == nil {
		p.segs = strings.Split(strings.TrimPrefix(p.path, ":"), ":")
	}
	return p.segs
}

// gradleCaseInsensitive is GUtil.caseInsensitive() (base-services
// org/gradle/util/internal/GUtil.java 188-198): String.compareToIgnoreCase,
// then String.compareTo, ported over UTF-16 code units from the JDK that
// runs Gradle here (OpenJDK 27.0.1, java/lang/StringUTF16.java
// compareToCIImpl 692-726, compareCodePointCI 729-747, codePointIncluding
// 755-775; StringLatin1.compareToCI 240-258 gives the same order for Latin-1
// strings). Character.toUpperCase/toLowerCase are Go's unicode tables: a
// character whose case mapping differs between the two Unicode versions is
// a known difference.
func gradleCaseInsensitive(a, b string) int {
	x, y := utf16.Encode([]rune(a)), utf16.Encode([]rune(b))
	if c := gradleCompareToCI(x, y); c != 0 {
		return c
	}
	// String.compareTo: the first differing unit, else the lengths.
	for i := 0; i < len(x) && i < len(y); i++ {
		if x[i] != y[i] {
			return int(x[i]) - int(y[i])
		}
	}
	return len(x) - len(y)
}

func gradleCompareToCI(x, y []uint16) int {
	for k1, k2 := 0, 0; k1 < len(x) && k2 < len(y); k1, k2 = k1+1, k2+1 {
		cp1, cp2 := rune(x[k1]), rune(y[k2])
		if cp1 == cp2 || gradleCompareCodePointCI(cp1, cp2) == 0 {
			continue
		}
		cp1, n1 := gradleCodePointIncluding(x, cp1, k1)
		k1 += n1
		cp2, n2 := gradleCodePointIncluding(y, cp2, k2)
		k2 += n2
		if d := gradleCompareCodePointCI(cp1, cp2); d != 0 {
			return d
		}
	}
	return len(x) - len(y)
}

func gradleCompareCodePointCI(cp1, cp2 rune) int {
	cp1, cp2 = unicode.ToUpper(cp1), unicode.ToUpper(cp2)
	if cp1 != cp2 {
		cp1, cp2 = unicode.ToLower(cp1), unicode.ToLower(cp2)
		if cp1 != cp2 {
			return int(cp1 - cp2)
		}
	}
	return 0
}

// gradleCodePointIncluding: a surrogate pair's code point, and 1 when the
// pair's second unit was taken (the JDK's negated return).
func gradleCodePointIncluding(s []uint16, cp rune, i int) (rune, int) {
	if !utf16.IsSurrogate(cp) {
		return cp, 0
	}
	if cp >= 0xDC00 { // low
		if i > 0 && s[i-1] >= 0xD800 && s[i-1] < 0xDC00 {
			return utf16.DecodeRune(rune(s[i-1]), cp), 0
		}
		return cp, 0
	}
	if i+1 < len(s) && s[i+1] >= 0xDC00 && s[i+1] < 0xE000 {
		return utf16.DecodeRune(cp, rune(s[i+1])), 1
	}
	return cp, 0
}

// gradleProjectBuildFile: the settings' buildFileName, else the first of
// build.gradle, build.gradle.kts (ScriptingLanguages: .gradle, .gradle.kts,
// .gradle.dcl in that order; a .dcl script is not read).
func gradleProjectBuildFile(t *gradleTree, p *gProject) string {
	names := []string{"build.gradle", "build.gradle.kts", "build.gradle.dcl"}
	if p.buildFileName != "" {
		names = []string{p.buildFileName}
	}
	for _, n := range names {
		f := filepath.Join(p.dir, n)
		if _, ok := t.gradleFile(f); ok {
			if strings.HasSuffix(n, ".dcl") {
				return ""
			}
			return f
		}
	}
	return ""
}

// namedBuildFile: the file at path, which has no default build-file name
// (build.gradle, build.gradle.kts), is a project's build file by its
// build's settings (buildFileName, 0.29.317): a literal
// project(':a').buildFileName or rootProject.buildFileName, or the loop
// over rootProject.children Gradle's documentation shows. The walk offers
// it to the reader only then (Walk.kindsFor); before, such files were
// never read (the G0 lab's fourth run: 519 rows, 20.5%). No settings file
// above it: no evaluation is started to say no (review, F3). Settings the
// reader does not evaluate name no file here: round 1 took Gradle's
// <dir>/<dir>.gradle form for them, which needed three narrowings in two
// rounds (F2, R2-1, R2-1b), and is taken out (manifest-readers.md): such a
// build's custom files stay unread, as before 0.29.317.
func (t *gradleTree) namedBuildFile(path string) bool {
	path = filepath.Clean(path)
	if !t.mayBeNamed(path) {
		return false
	}
	return t.evalFor(path).names(path)
}

// names: the build makes the file at path a project's build file, or it
// failed as a whole (the work bound, a gradle.properties Gradle refuses, a
// file of it not read, a reader defect) where it cannot say the file is no
// project's: before its projects were placed (placed), or under a directory
// whose status is not known (whole-branch review of 0.29.315-0.29.319, D-1:
// Spring's <module>.gradle files of such a build were neither read nor
// claimed, and the collector deleted their earlier rows while the default
// files recorded the failure). Such a file is claimed, and the failure
// every file of the build gets is its answer (gradleEvalDeclared): the
// collector carries its earlier rows. No scan is added: the walk asks once
// per file it already visits, and the build is evaluated once.
func (e *gEval) names(path string) bool {
	p, why := e.status(path)
	if p != nil || e.untrustedNamed[filepath.Clean(path)] {
		return true
	}
	failed := e.broken != nil || e.over || e.unread != ""
	return failed && (!e.placed || why == model.VersionReasonValueNotRead)
}

// namedBuildFileByPath is namedBuildFile for a file too large to read
// (Walk.DeclaredKind): no evaluation is started, as one would read the file
// (review, F1). Evaluations already made answer, chosen as evalFor chooses
// (round 2, R2-3): the outermost build whose settings make the file a
// project's, or say its status is not known; else the build stage A finds
// for it. Where a build that would answer was not evaluated yet, Gradle's
// own form <dir>/<dir>.gradle with no build.gradle beside it is taken: the
// file is then recorded as a manifest that was not read, an honest note
// where it is a script (it is given no rows).
func (t *gradleTree) namedBuildFileByPath(path string) bool {
	path = filepath.Clean(path)
	if !t.mayBeNamed(path) {
		return false
	}
	if readBound.Load() != nil {
		// A process with a read bound (the child that reads a clone): the
		// evaluation reads within it (gradleOpenRead, round 2, R2-2), so
		// the answer is Read's own (round 3, R3-3: a named file of any form
		// too large to read was left unrecorded).
		return t.namedBuildFile(path)
	}
	var roots []string
	for d := filepath.Dir(path); t.within(d); d = filepath.Dir(d) {
		if t.gradleIsBuildRoot(d) {
			roots = append(roots, d)
		}
		if d == t.root {
			break
		}
	}
	for k := len(roots) - 1; k >= 1; k-- {
		e, made := t.evals[roots[k]]
		if !made {
			return t.dirNamedBuildFile(path)
		}
		if e.names(path) {
			return true
		}
		if _, why := e.status(path); why == model.VersionReasonValueNotRead {
			return false
		}
	}
	e, made := t.evals[t.gradleBuildRoot(filepath.Dir(path))]
	if !made {
		return t.dirNamedBuildFile(path)
	}
	return e.names(path)
}

// mayBeNamed: the path is inside the clone, is not a settings file, and has
// a build root above it (a directory with a settings file, or a buildSrc):
// only settings name a build file. The roots are asked once per directory
// (gradleIsBuildRoot keeps its answers).
func (t *gradleTree) mayBeNamed(path string) bool {
	if !t.within(path) || strings.HasPrefix(filepath.Base(path), "settings.") {
		return false
	}
	for d := filepath.Dir(path); t.within(d); d = filepath.Dir(d) {
		if t.gradleIsBuildRoot(d) {
			return true
		}
		if d == t.root {
			break
		}
	}
	return false
}

// dirNamedBuildFile: Gradle's own form of a named build file,
// <dir>/<dir>.gradle[.kts], in a directory with no build.gradle[.kts].
func (t *gradleTree) dirNamedBuildFile(path string) bool {
	dir := filepath.Dir(path)
	stem := strings.TrimSuffix(strings.TrimSuffix(filepath.Base(path), ".kts"), ".gradle")
	if stem != filepath.Base(dir) {
		return false
	}
	for _, n := range []string{"build.gradle", "build.gradle.kts"} {
		if _, ok := t.gradleFile(filepath.Join(dir, n)); ok {
			return false
		}
	}
	return true
}

// markUnknownUnder records a directory under which no project status is
// known (status).
func (e *gEval) markUnknownUnder(dir string) {
	if e.unknownUnder == nil {
		e.unknownUnder = map[string]bool{}
	}
	e.unknownUnder[filepath.Clean(dir)] = true
}

// status says what a build file is: its project, or why it has none.
func (e *gEval) status(path string) (*gProject, string) {
	if e.t.gradleIsLink(path) {
		// The file is a link: Gradle names a build file by the file the
		// link leads to (Project.getBuildFile is canonical); this path is
		// no project's.
		return nil, model.VersionReasonNotAProject
	}
	if p, ok := e.byFile[filepath.Clean(path)]; ok {
		if p.unoffered {
			return nil, model.VersionReasonValueNotRead
		}
		return p, ""
	}
	if p, ok := e.byFile[e.t.gradleFileID(path)]; ok {
		if p.unoffered {
			return nil, model.VersionReasonValueNotRead
		}
		return p, "" // a project whose build file is this one through a link
	}
	dir := filepath.Dir(path)
	if e.unknownAll {
		return nil, model.VersionReasonValueNotRead
	}
	// (The filesystem root counts as any other recorded directory: the old
	// prefix test never matched "/", review of 0.29.317, round 24, R24-4.)
	for d := dir; ; d = filepath.Dir(d) {
		if e.unknownUnder[d] {
			return nil, model.VersionReasonValueNotRead
		}
		if up := filepath.Dir(d); up == d {
			break
		}
	}
	return nil, model.VersionReasonNotAProject
}

// descendants are p's projects below it, in Gradle's order.
func (e *gEval) descendants(p *gProject) []*gProject {
	var out []*gProject
	var walk func(q *gProject)
	walk = func(q *gProject) {
		for _, c := range q.children {
			out = append(out, c)
			walk(c)
		}
	}
	walk(p)
	e.charge(len(out))
	sort.Slice(out, func(i, j int) bool { return out[i].idx < out[j].idx })
	return out
}

// evaluate configures one project (ProjectState.ensureConfigured).
func (e *gEval) evaluate(p *gProject) {
	if p.evaluated || p.evaluating {
		return
	}
	if p.parent != nil {
		// Gradle configures every ancestor before a project, an
		// evaluationDependsOn(':a:b') included (ProjectState.ensureConfigured;
		// review of 0.29.317, round 2, R2-1: the plugins an ancestor asks
		// for were not known when the child was read). A parent being
		// evaluated (evaluationDependsOnChildren) is left as it is.
		e.evaluate(p.parent)
		if p.evaluated || p.evaluating {
			// The parent's script evaluated it (evaluationDependsOnChildren,
			// an evaluationDependsOn of its own): Gradle configures a project
			// once (review of 0.29.317, round 3, R3-1).
			return
		}
	}
	p.evaluating = true
	defer func() { p.evaluating, p.evaluated = false, true }()
	if p.buildFile != "" {
		content, ok := e.read(p.buildFile)
		if ok {
			e.runScript(p.buildFile, content, p, p.buildFile, nil, true)
		}
	}
	// The hooks run once the script has: an afterEvaluate registered while
	// they run finds the project evaluated (and is run as code the reader
	// cannot place, evBlock), never queued again.
	after := p.after
	p.after = nil
	p.evaluated = true
	for _, d := range after {
		e.runRange(d, p)
	}
}

// runScript runs one whole script on a target: phase 1 (top-level
// buildscript {} and plugins {} blocks) when twoPhase, then the rest.
func (e *gEval) runScript(path, content string, target *gProject, manifest string, locals *gLocals, twoPhase bool) {
	x := e.index(path, content)
	scope := &gLocals{m: map[string]gVal{}, parent: locals}
	if twoPhase {
		toks := x.toks
		depth := 0
		atStart := true
		// Each run of the loop is O(1) bar the annotation's head and the
		// blocks it runs (each charged), and it stops at the work bound
		// (round 8, C8-1: an uncharged rescan per line went on for minutes
		// past it).
		for i := 0; i < len(toks) && !e.over; i++ {
			tk := toks[i]
			switch {
			case tk.kind == 'p' && tk.text == "{":
				depth++
				atStart = true
				continue
			case tk.kind == 'p' && tk.text == "}":
				depth--
				atStart = true
				continue
			case tk.kind == 'n':
				atStart = true
				continue
			}
			if atStart {
				// An annotation is no statement head (round 7, Z-1:
				// @Suppress("DSL_SCOPE_VIOLATION") plugins { on one line).
				if j := x.annotationEnd(e, i); j > i {
					i = j - 1
					continue
				}
			}
			if depth == 0 && atStart && tk.kind == 'i' && (tk.text == "buildscript" || tk.text == "plugins") &&
				i+1 < len(toks) && toks[i+1].kind == 'p' && toks[i+1].text == "{" {
				end := e.blockEnd(path, i+1)
				b := e.builder(path, x, target, manifest, scope)
				b.evWalk(toks, i, end, false)
				e.collect(b)
				e.applyPlugins(b, target, manifest)
				i = end - 1
				atStart = true
				continue
			}
			atStart = false
		}
	}
	b := e.builder(path, x, target, manifest, scope)
	b.evWalk(x.toks, 0, len(x.toks), twoPhase)
	e.collect(b)
}

// runRange runs a closure's body (d.lo..d.hi of a file already indexed) on
// a target: its scope carries the closure's cut (gLocals), and the run is
// inside a closure Gradle runs later when the closure was read in one.
func (e *gEval) runRange(d gDeferred, target *gProject) {
	x, ok := e.toks[d.file]
	if !ok || e.over {
		return
	}
	b := e.builder(d.file, x, target, d.manifest, &gLocals{m: map[string]gVal{}, parent: d.locals, cut: d.cut})
	if d.poison {
		b.ev.poison++
	}
	b.ev.later, b.ev.configured = d.later, d.configured
	// { p -> ... }: p is the project the closure runs on (afterEvaluate's
	// Action<Project>), as for a block run on a project (evRunBody;
	// whole-chunk review round 5, G5-6: p.dependencies { } was another
	// object's closure, and its rows were dropped in silence).
	lo := d.lo
	b.ev.param, lo = gradleClosureParam(x.toks, lo, d.hi)
	if d.notProject {
		// The parameter is another object (G6-I8): a local of no value
		// known, and the body a closure of that object (its it is not the
		// project either).
		if b.ev.param != "" {
			e.setLocal(b.ev.locals, b.ev.param, gVal{})
		}
		b.ev.param = ""
		b.ev.object++
	}
	b.evWalk(x.toks, lo, d.hi, false)
	e.collect(b)
}

// gradleClosureParam reads a closure's one parameter, { p -> ... }, at the
// start of its body lo..hi: the parameter and where the body goes on, or
// "" and lo.
func gradleClosureParam(toks []gradleTok, lo, hi int) (string, int) {
	k := lo
	for k < hi && toks[k].kind == 'n' {
		k++
	}
	if k+2 < hi && toks[k].kind == 'i' && toks[k+1].text == "-" && toks[k+2].text == ">" {
		return toks[k].text, k + 3
	}
	return "", lo
}

// gEvalCtx is what a gradleBuild knows while it is read by the evaluator.
type gEvalCtx struct {
	e         *gEval
	target    *gProject
	file      string
	manifest  string
	locals    *gLocals
	level     int    // the depth of blocks open in evWalk (gLocals.level)
	poison    int    // > 0: every name set is unknown (an unknown condition)
	object    int    // > 0: inside a closure of another object
	task      int    // > 0: inside a task's closure (its ext is the task's)
	eager     int    // > 0: inside an eager task's closure (task x { }, tasks.create)
	objBlock  bool   // the assignment being read stands in a closure of another object
	aliasName string // the name an assignment writes, when it was written through an alias (def e = ext; e.v)
	deferred  int    // > 0: inside a closure that runs later, or never (plugins.withId, tasks.register, a stored closure)
	afterConf int    // > 0: inside one of them that runs once every project is configured (gradleConfiguredBlock)
	// later, configured: the block this run reads was read inside such a
	// closure (a block run from one, evRunBody; an afterEvaluate registered
	// in one), and inside one that runs once every project is configured.
	later, configured bool
	rootExt           int // > 0: inside rootProject.ext { } (its plain names are the root's extra properties)
	inExt             int // > 0: inside ext { }, ext.with { } (its plain names are extra properties, never version/group)
	projQual          bool
	owner             string
	ownerP            *gProject // the project "root" means (evOwner)
	extNS             bool      // the name is written on the extra properties (ext.x), never a project's own
	param             string    // the closure's parameter that names the target ({ p -> })
	explicit          bool
	local             bool
	site              int
	depth             int
	sets              int // names set so far (evSet), for the safety net in evWalk
}

// evBegin notes, for the assignment about to be read, whose name its written
// name is (evOwner) and whether it declares a local (def, val, var).
func (b *gradleBuild) evBegin(written string, declared bool) {
	if b.ev == nil {
		return
	}
	b.evOwner(written)
	b.ev.local = declared && !b.ev.explicit && b.ev.owner == ""
}

func (b *gradleBuild) evEnd() {
	if b.ev == nil {
		return
	}
	b.ev.owner, b.ev.explicit, b.ev.extNS, b.ev.local, b.ev.ownerP, b.ev.projQual = "", false, false, false, nil, false
	b.ev.objBlock, b.ev.aliasName = false, ""
}

// evWild: a statement that sets a name the reader cannot work out (ext.set
// with a computed name): any name of the project it runs on.
func (b *gradleBuild) evWild(written string) {
	b.evOwner(written)
	switch {
	case b.ev.task > 0 && b.ev.owner == "":
	case b.ev.owner == "root":
		b.ev.e.setWild(b.ev.e.projects[":"])
	case b.ev.owner == "gradle":
		b.ev.e.gextWild = true
	default:
		b.ev.e.setWild(b.ev.target)
	}
	b.evEnd()
}

// setWild: from here every name of p is unknown until it is assigned again,
// the ones it has too (the statement could have set them).
func (e *gEval) setWild(p *gProject) {
	// Charged per project too: the callers that mean "any project" call it
	// for every project (review 46, H2).
	e.charge(len(p.ext) + 1)
	for k := range p.ext {
		p.ext[k] = gVal{}
	}
	p.wild = true
}

// evByProject reads `val x: T by project` (Kotlin): the project property x.
func (b *gradleBuild) evByProject(name, on string) {
	p := b.ev.target
	if on == "rootProject" {
		p = b.ev.e.projects[":"]
	}
	v, ok := b.ev.e.lookupOn(p, name)
	if !ok {
		v = gVal{}
	}
	b.ev.declare(name, v)
}

// evSiteOf is a declaration's place for collect.
func (b *gradleBuild) evSiteOf(group, artifact, config string, platform bool) string {
	if b.ev == nil {
		return ""
	}
	return fmt.Sprintf("%s#%d#%s#%s:%s#%t", b.ev.file, b.ev.site, config, group, artifact, platform)
}

// gradleWritten is an expression's tokens as text, for a row's requirement.
func gradleWritten(toks []gradleTok) string {
	var sb strings.Builder
	for _, t := range toks {
		if sb.Len() > gradleInterpolatedLimit {
			break
		}
		if t.kind == 's' {
			sb.WriteString("'" + t.text + "'")
		} else if t.kind != 'n' {
			sb.WriteString(t.text)
		}
	}
	return sb.String()
}

func (e *gEval) builder(path string, x *gradleIndex, target *gProject, manifest string, locals *gLocals) *gradleBuild {
	b := &gradleBuild{own: map[string]string{}, conflicted: map[string]bool{}, libs: e.libs,
		idx: x}
	b.ev = &gEvalCtx{e: e, target: target, file: path, manifest: manifest, locals: locals}
	return b
}

// collect moves a reading's declarations to the manifest they are written
// in. A declaration that runs on several projects (a root file's
// subprojects { dependencies {} }) is one row: kept when every project gives
// it the same version, withheld (value_not_read) when they differ.
func (e *gEval) collect(b *gradleBuild) {
	if b.ev.manifest == "" {
		return
	}
	m := e.manifests[b.ev.manifest]
	if m == nil {
		m = &gManifest{bySite: map[string]int{}}
		e.manifests[b.ev.manifest] = m
		e.mOrder = append(e.mOrder, b.ev.manifest)
	}
	tag := ""
	if b.ev.target != nil {
		tag = b.ev.target.path
	}
	for k := range b.boms {
		b.boms[k].evTarget = tag
	}
	for k := range b.managed {
		b.managed[k].evTarget = tag
	}
	for _, d := range b.decls {
		d.evTarget = tag
		site := d.evSite
		if site != "" {
			if at, ok := m.bySite[site]; ok {
				if prev := m.decls[at]; prev.version != d.version || prev.reason != d.reason {
					m.decls[at].version, m.decls[at].reason = "", model.VersionReasonValueNotRead
				}
				m.decls[at].evTargets = gradleBitSet(m.decls[at].evTargets, b.ev.target)
				continue
			}
			d.evTargets = gradleBitSet(nil, b.ev.target)
			m.bySite[site] = len(m.decls)
		}
		m.decls = append(m.decls, d)
		m.site = append(m.site, site)
	}
	b.decls = nil
	m.repos = append(m.repos, b.repos...)
	for range b.repos {
		m.repoTarget = append(m.repoTarget, tag)
	}
	m.boms = append(m.boms, b.boms...)
	m.managed = append(m.managed, b.managed...)
	for id, v := range b.plugins {
		if b.ev.target != nil && b.ev.manifest == b.ev.target.buildFile {
			if m.plugins == nil {
				m.plugins = map[string]string{}
			}
			m.plugins[id] = v
		}
	}
}

// gradleBitSet adds p (by its place in Gradle's order) to a declaration's
// projects.
func gradleBitSet(bits []uint64, p *gProject) []uint64 {
	if p == nil {
		return bits
	}
	w := p.idx / 64
	for len(bits) <= w {
		bits = append(bits, 0)
	}
	bits[w] |= 1 << (uint(p.idx) % 64)
	return bits
}

// gradleBitHas: p is one of the projects.
func gradleBitHas(bits []uint64, p *gProject) bool {
	if p == nil {
		return false
	}
	w := p.idx / 64
	return w < len(bits) && bits[w]&(1<<(uint(p.idx)%64)) != 0
}

// ---- stage C: the settings file.

// settings evaluates the build's settings file (the first of
// settings.gradle, settings.gradle.kts). What it can do: include, the
// directories and build file names of projects, included builds,
// gradle.ext, gradle.allprojects hooks. A statement that could change the
// project set and is not evaluated makes the status of the directories it
// could add unknown.
func (e *gEval) settings(root *gProject) {
	var path, content string
	for _, n := range []string{"settings.gradle", "settings.gradle.kts", "settings.gradle.dcl"} {
		p := filepath.Join(e.root, n)
		if c, ok := e.read(p); ok {
			path, content = p, c
			break
		}
		if e.t.gradleExists(p) {
			// There but not read (too large, or a .dcl script): the project
			// set is not known.
			e.unknownAll = true
			return
		}
	}
	if path == "" {
		return
	}
	e.settingsFile = path
	x := e.index(path, content)
	// The settings file's repositories, read as the syntax they are (the
	// repositories reader of the build files): they serve every project
	// (dependencyResolutionManagement) or the plugins.
	sb := &gradleBuild{own: map[string]string{}, conflicted: map[string]bool{}, idx: x}
	sb.walk(x.toks, true)
	e.t.noteRepositories(path, sb)
	e.settingsRepo = sb.repos
	s := &gSettingsEval{e: e, x: x, path: path, vars: map[string]gVal{}, listLimit: len(content) + gradleInterpolatedLimit}
	if !e.charge(len(x.toks)) || gradleSettingsOverridePlugins(x.toks) {
		e.pmOverrides = true
	}
	s.walk(0, len(x.toks), nil, false)
	s.applyDefaultName()
	s.dropUntrustedNames()
	e.includedBuildLogic(x.toks)
}

// gradleSettingsOverridePlugins: the settings tokens mention a plugin
// resolution strategy (resolutionStrategy, eachPlugin, useVersion,
// useModule), wherever written (a pluginManagement block, a dotted
// statement, a settingsEvaluated hook), or apply a script (which may hold
// one). Blanket on purpose (review of 0.29.317, round 8): the only
// statements that override a version a build file writes; an unread
// pluginManagement plugins entry or local does not (Gradle keeps the
// written version: Quarkus's and Flutter's settings templates).
func gradleSettingsOverridePlugins(toks []gradleTok) bool {
	for _, t := range toks {
		if t.kind != 'i' {
			continue
		}
		for _, seg := range strings.Split(t.text, ".") {
			switch {
			case seg == "resolutionStrategy", seg == "eachPlugin", seg == "useVersion", seg == "useModule",
				seg == "apply", strings.HasPrefix(seg, "apply("):
				// Any apply (round 10, R10-1): a script is applied in many
				// spellings (wrapped, apply { from .. }, a map), and round 9's
				// apply-from rule stored a wrong version for the rest;
				// apply false and Kotlin's .apply { } withhold too, a lost
				// precision only.
				return true
			}
		}
	}
	return false
}

// dropUntrustedNames: a build-file name the settings gave (a literal
// project(':x').buildFileName or rootProject.buildFileName, the children
// loop) is trusted only when every buildFileName, setBuildFileName,
// projectDir or setProjectDir mention in the settings is one the evaluator
// applied (consume: no setter, findProject, undecided if, hook, unread
// children loop or other form it did not read), and the settings hold no
// apply (a script may name a file) and no return (the statements
// after it may not run). (unknownAll alone is too coarse: Spring
// Framework's projectsLoaded hook sets it.)
// Otherwise the names are read as 0.29.316 read them (gradleName316). Blanket, the loop's rule
// made the settings' (review of 0.29.317, round 12, R12-1 to R12-3: a later
// change of any form the reader does not follow left the earlier name's file
// read with versions). A lost gain at worst: 0.29.316's answer.
func (s *gSettingsEval) dropUntrustedNames() {
	named := false
	for _, p := range s.e.projects {
		named = named || p.buildFileName != "" || p.nameUndecided
	}
	if !named {
		return // no name given: nothing to drop, and no status changed (freemarker's apply)
	}
	if !s.nameUndecided && !gradleSettingsMayMoveFiles(s.e, s.x.toks) && !s.unconsumedFileName() && !s.valuesMayChange() {
		return
	}
	// The files 0.29.316's own names gave (name316: the decided
	// project(':x').buildFileName assignments), other than a default-named
	// one (0.29.316 offered build.gradle and build.gradle.kts, so what it
	// reads of them is unchanged): claimed as failed (names,
	// gradleEvalDeclared), so an earlier collection's rows are kept, not
	// deleted as fixed (round 3, L-1). Never the names this reader gave and
	// now distrusts (a children loop's, a root's): those are the stale or
	// invented files (an orphan c/c.gradle Gradle never reads), whose rows
	// would be carried forever (round 4 of the review of 0.29.315 to
	// 0.29.322, Q-1). 0.29.316 never named a loop's files, so a loop the
	// reader does not read has nothing to claim either (Q-2). One entry a
	// project, charged.
	//
	// Nor a name316 that a later statement may override (round 5 of the
	// review of 0.29.315 to 0.29.323, R-8: project(':a').buildFileName =
	// 'a.gradle' and then a children loop to ${p.name}-x.gradle; Gradle
	// 9.9.3 reads a/a-x.gradle, WB/r5-R/or-declo.txt, and a/a.gradle was
	// claimed failed every cycle, its earlier rows carried forever): a
	// file-name mention after its statement that no statement consumed, or
	// that a root name consumed (overrideAt). Its rows are then
	// deleted as fixed, never carried: a lost row at worst. A mention
	// before it in a closure run later (a hook) is not followed (worklist).
	//
	// Only a mention that can name the project overrides its name (round 6
	// of the review of 0.29.315 to 0.29.324, X-2 and V-6: every later
	// mention dropped every project's claim, so a later
	// rootProject.buildFileName, another project's undecided name or a
	// println 'buildFileName' deleted a/a.gradle's earlier rows where Gradle
	// 9.9.3 reads a/a.gradle, WB/r6-X/oq3, WB/r6-V/or-v2.txt L01, L03; 8
	// claims of Tencent-TDS/KuiklyUI's real settings): a root name
	// overrides the root's alone, a write on a decided project(..) that
	// project's alone (mentionTarget), and a mention that only reads the
	// name or is a value (gradleFileMentionReadOnly) none.
	s.e.charge(len(s.e.projects))
	anyAfter, after := s.overridesAfter()
	for _, p := range s.e.projects {
		if p.name316 == "" || p.dirUnknown || gradleDefaultBuildFileName(p.name316) || anyAfter >= p.name316At {
			continue
		}
		if k, ok := after[p]; ok && k >= p.name316At {
			continue
		}
		if s.e.untrustedNamed == nil {
			s.e.untrustedNamed = map[string]bool{}
		}
		s.e.untrustedNamed[filepath.Join(p.dir, p.name316)] = true
	}
	for _, p := range s.e.projects {
		gradleName316(p)
	}
	// The status marks are 0.29.316's: every statement it did not read
	// marks for itself as it did then, the setters it did not mark do not
	// (round 19, R19-1), and the statements 0.29.317 reads but 0.29.316
	// marked (a root's name, the children loop) mark here (R19-2: unmarked,
	// a dropped root name inside a nested build was read with that build's
	// values). No blanket mark (round 18, R18-1: it reached buildSrc and
	// every nested build through evalFor).
	if s.read317 {
		s.e.unknownAll = true
	}
}

// gradleName316: settings the reader does not trust are read exactly as
// 0.29.316 read them (operator decision 2026-12-10, after round 16; rounds
// 10 to 15 each modelled an "unknown" file and each produced a wrong
// version). 0.29.316 followed only the decided project(':x').buildFileName
// assignments (name316): that name is the project's script, a file other
// than a default one not offered as a manifest (0.29.316 never offered
// one); a root's or a loop's name, which it did not follow, is gone (round
// 16, R16-1: an untrusted custom root script ran where Gradle may not run
// it; R16-4: a decided name after an undecided run, './build.gradle').
//
// A project an undecided name assignment named and no decided one did
// (nameUndecided, no name316) keeps its default script, run, but not
// offered (unoffered): Gradle reads the file the undecided name gives
// (the whole-branch review of 0.29.315 to 0.29.328, round 11, A11-1: a
// decided name hidden in a nested Kotlin comment, which 0.29.328 read as
// code, left the default a/build.gradle.kts read with versions where
// Gradle 9.9.3 reads a/x.gradle.kts, WB/r11-A/or-m.txt m01, m02, and
// or-n.txt n05).
func gradleName316(p *gProject) {
	p.buildFileName = p.name316
	p.unoffered = p.name316 != "" && !gradleDefaultBuildFileName(p.name316) ||
		p.name316 == "" && p.nameUndecided
}

// gradleDefaultBuildFileName: the name's file is build.gradle or
// build.gradle.kts, whatever directory it names ('./build.gradle', round 16,
// R16-4; 'gradle/build.gradle', '../b/build.gradle', round 17, R17-1):
// 0.29.316 offered exactly the default-named files.
func gradleDefaultBuildFileName(n string) bool {
	n = filepath.Base(filepath.Clean(n))
	return n == "build.gradle" || n == "build.gradle.kts"
}

// consume marks the file-name mentions in [lo, hi) as applied.
// fileNames is in token order, so the range is found by binary search, and
// the call is charged (review of 0.29.317, round 13, R13-1: a scan of every
// mention per applied statement, uncharged, cost N*F: 126 s for one build).
func (s *gSettingsEval) consume(lo, hi int) {
	s.renamesAnywhere() // the one pass, which finds the positions
	if s.consumed == nil {
		s.consumed = map[int]bool{}
	}
	n := 1
	for i := sort.SearchInts(s.fileNames, lo); i < len(s.fileNames) && s.fileNames[i] < hi; i++ {
		s.consumed[s.fileNames[i]] = true
		n++
	}
	s.e.charge(n)
}

// overrideAt marks the file-name mentions in [lo, hi), which consume has
// just consumed, as overriding an earlier decided name (R-8); charged as
// consume is.
func (s *gSettingsEval) overrideAt(lo, hi int) {
	if s.overrides == nil {
		s.overrides = map[int]bool{}
	}
	n := 1
	for i := sort.SearchInts(s.fileNames, lo); i < len(s.fileNames) && s.fileNames[i] < hi; i++ {
		s.overrides[s.fileNames[i]] = true
		n++
	}
	s.e.charge(n)
}

// overridesAfter: the last file-name mention that may override an earlier
// decided name of any project (anyAfter; -1 none), and, per project, the
// last that may override that project's alone (after; mentionTarget). A
// mention may override when no statement consumed it or a root name
// consumed it (overrideAt), and it writes a name
// (gradleFileMentionReadOnly). One charged pass.
func (s *gSettingsEval) overridesAfter() (anyAfter int, after map[*gProject]int) {
	s.renamesAnywhere()
	s.e.charge(len(s.fileNames))
	anyAfter, after = -1, map[*gProject]int{}
	for _, k := range s.fileNames {
		if s.consumed[k] && !s.overrides[k] || gradleFileMentionReadOnly(s.x.toks, k) {
			continue
		}
		if p := s.mentionTarget(k); p != nil {
			after[p] = max(after[p], k)
		} else {
			anyAfter = max(anyAfter, k)
		}
	}
	return anyAfter, after
}

// mentionTarget: the one project whose file the file-name mention at k
// names, when it is written on a decided one (nil otherwise): a
// project(':x') or settings.project(':x') of a plain literal followed by
// .buildFileName, .setBuildFileName, .projectDir, .setProjectDir or a
// subscript of one (a project the settings include; ':' the root), or
// rootProject's (settings.rootProject's) own (round 6 of the review of
// 0.29.315 to 0.29.324, X-2, V-6). Read from the tokens, so a statement
// the walk does not run (a hook, a closure called later) is read alike (a
// later project(':b').buildFileName in a settingsEvaluated hook keeps a's
// claim: Gradle 9.9.3 reads a/a.gradle, WB/fix15/or/oracle-f15.txt f05). A
// child keeps its directory when its parent's moves (Gradle 9.9.3 reads
// a/b/b.gradle after project(':a').projectDir = file('x'), f02), so a
// directory names the project's own file alone. O(1).
func (s *gSettingsEval) mentionTarget(k int) *gProject {
	toks := s.x.toks
	is := func(j int, text string) bool {
		return j >= 0 && j < len(toks) && toks[j].kind == 'p' && toks[j].text == text
	}
	t := toks[k]
	j := -1 // the ")" of project(..)
	switch {
	case t.kind == 'i':
		text := strings.TrimPrefix(t.text, "settings.")
		if root, field, ok := strings.Cut(text, "."); ok && root == "rootProject" && gradleNamesAFile(field) {
			return s.e.projects[":"]
		}
		switch {
		case strings.HasPrefix(t.text, ".") && gradleNamesAFile(t.text[1:]):
			j = k - 1
		case gradleNamesAFile(t.text) && is(k-1, "."):
			j = k - 2
		}
	case t.kind == 's' && is(k-1, "[") && is(k+1, "]"):
		j = k - 2
	}
	if j < 3 || !is(j, ")") || toks[j-1].kind != 's' || toks[j-1].interp && strings.Contains(toks[j-1].text, "$") || !is(j-2, "(") ||
		toks[j-3].kind != 'i' || toks[j-3].text != "project" && toks[j-3].text != "settings.project" {
		return nil
	}
	if lit := toks[j-1].text; lit != ":" {
		return s.e.projects[":"+strings.TrimPrefix(lit, ":")]
	}
	return s.e.projects[":"]
}

// gradleFileMentionReadOnly: the file-name mention at k names no
// project's file, in a form proven to read it (round 7 of the review of
// 0.29.315 to 0.29.325, Y-3: round 6 took every form but =, += and a
// literal key for a read, so project(':a').buildFileName -= 'a' (C01,
// C32), invokeMethod('setBuildFileName', ..) (C02) and
// metaClass.setProperty(.., 'buildFileName', ..) (C34) kept a claim on a
// file Gradle 9.9.3 does not read, WB/r7-Y/or-y1.txt, carried every
// cycle): a plain buildFileName or projectDir (a word or a last segment)
// read as a value, its next token ending the expression or comparing it
// (a line end, ;, ), ], }, a comma, ==, !=; x = p.buildFileName, println
// p.buildFileName, if (p.buildFileName == ..)) with no ++ or -- before it,
// or declared as a local (def buildFileName = .., Kotlin val: no
// project's name; Tencent-TDS/KuiklyUI); a string that is a print's whole
// argument (println 'buildFileName', println('buildFileName')) or a
// comparison's operand. Any other form may name one (a lost claim at
// worst: the file's earlier rows deleted, never carried).
// WB/fix17/or/oracle-f17.txt: Gradle 9.9.3 reads a/a2.gradle after each
// proven read (k01 to k07), a/z.gradle after a string held in a local and
// used as a key (c40), a/a2.gradlf after a prefix ++ (c41).
func gradleFileMentionReadOnly(toks []gradleTok, k int) bool {
	is := func(j int, text string) bool {
		return j >= 0 && j < len(toks) && toks[j].kind == 'p' && toks[j].text == text
	}
	// ends: the token at j ends the expression the mention is (or begins a
	// comparison of it). A line end ends it unless an assignment follows the
	// line ends (round 8 of the review of 0.29.315 to 0.29.326, A8-5:
	// project(':a').buildFileName NEWLINE = 'z.gradle', or +=, is a write;
	// Gradle 9.9.3 reads a/z.gradle, WB/r8-A/or-a3.txt C01 to C03). The line
	// ends skipped are the ones right after this mention's own token, so the
	// skips of all the mentions together pass each token once at most.
	ends := func(j int) bool {
		if j < len(toks) && toks[j].kind == 'n' {
			for j < len(toks) && toks[j].kind == 'n' {
				j++
			}
			return !gradleAssignAt(toks, j)
		}
		if j >= len(toks) {
			return true
		}
		switch {
		case is(j, ";"), is(j, ")"), is(j, "]"), is(j, "}"), is(j, ","):
			return true
		case is(j, "=") && is(j+1, "="), is(j, "!") && is(j+1, "="):
			return true
		}
		return false
	}
	compared := func(j int) bool { return is(j-1, "=") && (is(j-2, "=") || is(j-2, "!")) }
	t := toks[k]
	switch t.kind {
	case 's':
		if t.interp && strings.Contains(t.text, "$") {
			return false
		}
		print := func(j int) bool {
			return j >= 0 && toks[j].kind == 'i' && (toks[j].text == "println" || toks[j].text == "print")
		}
		switch {
		case is(k-1, "(") && print(k-2) && is(k+1, ")"):
			return true // println('buildFileName')
		case print(k-1) && (k < 2 || toks[k-2].kind == 'n' || is(k-2, ";") || is(k-2, "{") || is(k-2, "}")) && ends(k+1) && !is(k+1, "=") && !is(k+1, "!"):
			return true // println 'buildFileName'
		case compared(k) && ends(k+1), is(k+1, "=") && is(k+2, "=") || is(k+1, "!") && is(k+2, "="):
			return true // 'buildFileName' == x, x != 'buildFileName'
		}
		return false
	case 'i':
		field := t.text[strings.LastIndexByte(t.text, '.')+1:]
		if field != "buildFileName" && field != "projectDir" {
			return false
		}
		if k > 0 && toks[k-1].kind == 'i' && (toks[k-1].text == "def" || toks[k-1].text == "val" || toks[k-1].text == "var") {
			return true // a local of the name
		}
		// start: where the expression whose last segment it is begins (no
		// ++ or -- before it: ++project(':a').buildFileName, c41): the
		// token itself (p.buildFileName), the name before a separate dot,
		// or project('x') / settings.project('x') before it. A receiver of
		// any other shape (a call's result, a chain over a line end) is no
		// proven read.
		start, r := k, -1
		switch {
		case strings.HasPrefix(t.text, "."):
			r = k - 1
		case is(k-1, "."):
			r = k - 2
		}
		switch {
		case r < 0:
		case toks[r].kind == 'i':
			start = r
		case is(r, ")") && r >= 3 && toks[r-1].kind == 's' && is(r-2, "(") && toks[r-3].kind == 'i' &&
			(toks[r-3].text == "project" || toks[r-3].text == "settings.project"):
			start = r - 3
		default:
			return false
		}
		return ends(k+1) && !gradleIncDecAt(toks, start-2)
	}
	return false
}

// unconsumedFileName: a file-name mention no applied statement consumed.
func (s *gSettingsEval) unconsumedFileName() bool {
	s.renamesAnywhere()
	for _, k := range s.fileNames {
		if !s.consumed[k] {
			return true
		}
	}
	return false
}

// valuesMayChange: the settings may change a value the walk holds after
// it was read, which the walk does not follow: a plain write of a held
// name (n = .., v.f = .., at any depth: a loop body, an ext { } block, a
// closure, a braceless if) or a write the scan of writes finds (mods -= ..,
// mods.remove(..), removeAll, retainAll, <<; a computed name: any). The
// walk keeps a name's first value, so a build-file name, an include or the
// children loop read from it may be stale (whole-branch review of
// 0.29.315-0.29.320, round 2, H-1 and H-2: a/a.gradle read with versions
// where Gradle 9.9.3 reads a/z.gradle; c/c.gradle for a c Gradle never
// includes). Blanket, as the loop's rule (no model of reassignment): the
// settings are then untrusted, and 0.29.316's answer stands. A held name is
// one the walk's assignments set or a loop binds (held), or a
// gradle.properties name (a plain write in the settings makes a binding,
// which Gradle reads before the property: bn = 'z.gradle' over bn=a.gradle
// gives a/z.gradle).
//
// Round 3 of the review of 0.29.315 to 0.29.321 widened what counts, on
// the same blanket terms (Gradle 9.9.3, WB/r3-J/or1-or3.txt, orf.txt):
//   - J-1: a write names the settings' own name through ext., gradle.ext.,
//     settings., settings.ext. or extensions.extraProperties.
//     (gradleSettingsRoot), and any such write the walk's assignment arm
//     did not apply counts (applied: a closure called later, a method, a
//     try, 1.times { }, settings.with { }), as does a literal-named write
//     of a held name (ext.set('n', ..), setProperty('n', ..),
//     ext.setProperty, ext['n'] = .., ext.'n' = .., gradle.ext['n'] = ..);
//   - J-2: a call on a held name that is not a read
//     (gradleSettingsReadCalls: removeIf, removeAt, pop, subList(..).clear()
//     and any other) and a held name passed to a call that is neither a
//     read nor one of the settings' own (Collections.replaceAll(mods, ..));
//   - J-3: a declaration of a held or gradle.properties name the walk did
//     not apply (String bn = .., val bn: String = ..).
//
// The cost, accepted as a lost precision: an ext write inside a block whose
// own ext it is (dependencyResolutionManagement { ext.n = .. }, buildCache)
// and a sort() or unique() of a list now untrust the settings too.
// One pass over what the scans found.
func (s *gSettingsEval) valuesMayChange() bool {
	s.renamesAnywhere() // the one pass, which finds the plain writes
	if s.e.settingsWritesAll || s.litAll || s.computed {
		return true
	}
	// No charge of its own: the writes are positions and names the two
	// scans found, and both scans were charged (a charge here was not
	// observable; insight.md).
	held := func(name string) bool {
		_, prop := s.e.rootProps[name]
		return s.held[name] || prop
	}
	for _, k := range s.plainWrites {
		if root, _ := gradleSettingsRoot(s.x.toks[k].text); held(root) && !s.applied[k] {
			return true
		}
	}
	for name := range s.e.settingsWrites {
		if held(name) {
			return true
		}
	}
	for _, k := range s.decls {
		if held(s.x.toks[k].text) && !s.applied[k] {
			return true
		}
	}
	for _, name := range s.litWrites {
		if held(name) {
			return true
		}
	}
	for _, name := range s.entryWrites {
		if held(name) {
			return true
		}
	}
	// A write in a read closure: any root up its chain of read closures
	// (Y-2). Each mark is visited once: at most one a "{" token.
	seen := map[*gReadMark]bool{}
	for _, m := range s.entryMarks {
		for ; m != nil && !seen[m]; m = m.up {
			seen[m] = true
			if held(m.root) {
				return true
			}
		}
	}
	// A call on a string, or a string passed to a call, changes nothing it
	// holds (round 4 of the review of 0.29.315 to 0.29.322, N-3: 2 of 193
	// real settings, agorapulse/gru and bitvale/Switcher, lost their names
	// to useVersion(v), url v, v.replace(..), v.toInt()).
	for _, list := range [][]string{s.calls, s.args} {
		for _, name := range list {
			if held(name) && !s.isScalar(name) {
				return true
			}
		}
	}
	// A list or map used where it may be changed or reach another name
	// (round 4, N-1), or an assignment inside an interpolation (N-2).
	for _, list := range [][]string{s.uses, s.gUses} {
		for _, name := range list {
			if s.containers[name] {
				return true
			}
		}
	}
	return s.gAssign
}

// markApplied records that the walk's assignment arm applied the statement
// it is dispatching: its first plain write and first declared name
// (valuesMayChange does not count them). Found by binary search, charged.
func (s *gSettingsEval) markApplied() {
	s.renamesAnywhere()
	if s.applied == nil {
		s.applied = map[int]bool{}
	}
	s.e.charge(1)
	for _, list := range [][]int{s.plainWrites, s.decls} {
		if i := sort.SearchInts(list, s.stmtLo); i < len(list) && list[i] < s.stmtHi {
			s.applied[list[i]] = true
		}
	}
}

// gradleSettingsRoot: the name a settings chain begins with once the
// receivers that reach the settings' own extra properties are taken off
// (settings., gradle., ext., extra., extensions., extraProperties.):
// settings.ext.n, gradle.ext.n and ext.n all name n (round 3, J-1), and
// so do the script's binding, binding.n and binding.variables.n (round 4 of
// the review of 0.29.315 to 0.29.322, N-2; Gradle 9.9.3, WB/r4-N/or-n1N.txt
// N05, or-n3.txt N28: a/z.gradle); rest is what follows it ("" for none).
func gradleSettingsRoot(text string) (root, rest string) {
	for {
		first, after, more := strings.Cut(text, ".")
		switch first {
		case "settings", "gradle", "ext", "extra", "extensions", "extraProperties", "binding", "variables":
			if more {
				text = after
				continue
			}
		}
		return first, after
	}
}

// gradleSettingsRootOnly: every segment of text names the settings object
// or its extra properties or binding (settings, gradle, ext, extra,
// extensions, extraProperties, binding, variables, this): the value is the
// object itself, not a name it holds (round 5 of the review of 0.29.315 to
// 0.29.323, R-1, R-3, R-5). The getters of the same objects (getSettings,
// getExtensions, getExtraProperties, getBinding, getVariables) are roots
// too (round 6 of the review of 0.29.315 to 0.29.324, V-3: Gradle 9.9.3
// reads a/z.gradle after getBinding().setVariable(key, ..),
// WB/r6-V/or-v1.txt V13; in no settings file of the corpus).
func gradleSettingsRootOnly(text string) bool {
	for _, seg := range strings.Split(text, ".") {
		switch seg {
		case "settings", "gradle", "ext", "extra", "extensions", "extraProperties", "binding", "variables", "this",
			"getSettings", "getExtensions", "getExtraProperties", "getBinding", "getVariables":
		default:
			return false
		}
	}
	return text != ""
}

// gradleSettingsKeyedWrites are the calls whose first argument names what
// they set (gradleSettingsLiteralWriteAt reads a literal one).
var (
	gradleSettingsKeyedWrites = map[string]bool{"set": true, "setProperty": true, "put": true, "putAt": true, "putIfAbsent": true, "setVariable": true}
	// gradleSettingsBindingReads change nothing the binding holds.
	gradleSettingsBindingReads = map[string]bool{"getVariable": true, "hasVariable": true, "getVariables": true, "getProperty": true, "hasProperty": true}
	// gradleSettingsScopeCalls give their receiver to a closure, where it
	// may be written under another name (it, delegate, a parameter).
	gradleSettingsScopeCalls = map[string]bool{"with": true, "tap": true, "identity": true, "also": true, "let": true, "run": true,
		"configure": true, "use": true, "takeIf": true, "takeUnless": true}
)

// gradleSettingsSetter: the method m sets something (setValue, setX).
func gradleSettingsSetter(m string) bool {
	return len(m) > 3 && strings.HasPrefix(m, "set") && m[3] >= 'A' && m[3] <= 'Z'
}

// gradleSettingsComputedAt: the token at k writes a name the reader cannot
// read, or gives the settings object to something that may write through
// it (round 5 of the review of 0.29.315 to 0.29.323; Gradle 9.9.3 reads
// a/z.gradle in each, WB/r5-R/or-r1.txt, or-r2.txt, or-r34.txt). None of
// these shapes is in the 544 real settings files of the corpus, so each is
// a broad rule, not a model (operator, 2026-12-12):
//   - R-1, R-3: a keyed write (set, setProperty, put, putAt, putIfAbsent,
//     setVariable) on the settings object, its ext, extra or binding, or a
//     bare setProperty, whose first argument is not a plain
//     string literal (a variable, a gradle.properties name, a closure or
//     loop parameter, a concatenation: ext.set(key, ..), setProperty(k, v),
//     ext.set("" + "n", ..)); a subscript of one assigned whose index is
//     not (ext[it] = .., ext[k] += ..; a read, extra["v.$it"].toString(),
//     changes nothing: robfletcher/strikt);
//   - R-3: a call on the binding other than a read or a keyed write
//     (binding.variables.putAll([..])), and binding.variables << [..];
//   - R-5: the object itself passed, assigned or returned (f(ext),
//     with(settings), def s = settings), other than a Kotlin delegate (by
//     settings, by extra) or a word of a backticked plugin id
//     (`java-gradle-plugin`, `gradle-enterprise`: JLLeitschuh/ktlint-gradle,
//     nuhkoca/kotlin-modular-tdd-coroutines-mvvm), and a call that gives it
//     to a closure (settings.with { it.ext.n = .. }).
//
// Round 6 of the review of 0.29.315 to 0.29.324 (V-3; Gradle 9.9.3 reads
// a/z.gradle, WB/r6-V/or-v1.txt V11, V12, V16, V20, or-v3.txt X02, X05;
// none in the corpus): a keyed write or invokeMethod called on a chained
// receiver (extensions.getByName('ext').set(key, ..),
// binding.getVariables().put(key, ..), Kotlin getByType<..>().set(key, ..)),
// whatever its key, and invokeMethod anywhere (ext.invokeMethod('set', [..])).
//
// chained: the token is a call on a call's or a subscript's result, whose
// receiver the token does not show (otherwise not judged here). steps
// counts the tokens read ahead (a subscript's index, within
// gradleParamTokens: past it, taken for a write), which the caller charges.
func gradleSettingsComputedAt(toks []gradleTok, k int, chained bool) (computed bool, steps int) {
	text := toks[k].text
	is := func(j int, p string) bool {
		return j >= 0 && j < len(toks) && toks[j].kind == 'p' && toks[j].text == p
	}
	plain := func(j int) bool {
		return j < len(toks) && toks[j].kind == 's' && !(toks[j].interp && strings.Contains(toks[j].text, "$"))
	}
	recv, m := "", text
	if i := strings.LastIndexByte(text, '.'); i >= 0 {
		recv, m = text[:i], text[i+1:]
	}
	if chained {
		return gradleSettingsCallAt(toks, k) && (gradleSettingsKeyedWrites[m] || m == "invokeMethod"), 0
	}
	switch {
	case gradleSettingsRootOnly(text):
		if k > 0 && toks[k-1].kind == 'i' && toks[k-1].text == "by" {
			return false, 0 // a Kotlin delegate: by settings, by extra("x")
		}
		if is(k-1, "`") || is(k-1, "-") || is(k+1, "-") || is(k+1, "`") {
			return false, 0 // a word of a backticked plugin id
		}
		j := k + 1
		for j < len(toks) && toks[j].kind == 'n' {
			j++ // a chain continued on the next line
		}
		switch {
		case is(j, ".") || is(j, "?") && (is(j+1, ".") || is(j+1, "[")):
			return false, 0 // a property read or a call (judged at its name)
		case is(k+1, "["):
			if plain(k+2) && is(k+3, "]") {
				return false, 0 // a literal key (gradleSettingsLiteralWriteAt)
			}
			depth := 0
			for j := k + 1; j < len(toks) && steps <= gradleParamTokens; j++ {
				steps++
				switch {
				case is(j, "["):
					depth++
				case is(j, "]"):
					if depth--; depth == 0 {
						assign := is(j+1, "=") && !is(j+2, "=") && !is(j+2, "~") ||
							j+2 < len(toks) && toks[j+1].kind == 'p' && len(toks[j+1].text) == 1 &&
								strings.Contains("+-*/%|&^?", toks[j+1].text) && is(j+2, "=")
						return assign, steps
					}
				}
			}
			return true, steps // an index past the bound: taken for a write
		case is(k+1, "{"):
			return false, 0 // its own block (ext { .. }), which the walk reads
		case is(k+1, "<") && is(k+2, "<"):
			return true, 0
		}
		return true, 0 // the object itself, passed, assigned or returned
	case !is(k+1, "(") && !gradleSettingsCallAt(toks, k):
		return false, 0
	case m == "invokeMethod":
		return true, 0 // a method named by a value (V-3)
	case gradleSettingsKeyedWrites[m] && (recv == "" && m == "setProperty" || gradleSettingsRootOnly(recv)):
		return !is(k+1, "(") || !(plain(k+2) && (is(k+3, ",") || is(k+3, ")"))), 0
	case recv != "" && gradleSettingsRootOnly(recv) && gradleSettingsScopeCalls[m]:
		return true, 0
	case recv != "" && gradleSettingsRootOnly(recv) && (strings.Contains("."+recv+".", ".binding.") || strings.Contains("."+recv+".", ".variables.")):
		return !gradleSettingsReadCalls[m] && !gradleSettingsBindingReads[m], 0
	}
	return false, 0
}

// gradleSettingsReadCalls are the calls that change nothing their receiver
// holds (round 3, J-2: an allow-list, so a call it does not name is taken
// for a change). Not here, on purpose: sort, unique, reverse (Groovy's
// change a list in place), subList, keySet, values, entrySet, iterator
// (views a later call changes through), asList (the list itself).
var gradleSettingsReadCalls = map[string]bool{
	"each": true, "eachWithIndex": true, "forEach": true, "forEachIndexed": true, "collect": true, "collectEntries": true,
	"collectMany": true, "findAll": true, "find": true, "findResult": true, "findIndexOf": true, "filter": true, "filterNot": true,
	"map": true, "mapNotNull": true, "flatMap": true, "any": true, "every": true, "all": true, "none": true, "count": true,
	"size": true, "isEmpty": true, "isNotEmpty": true, "contains": true, "containsKey": true, "containsValue": true,
	"containsAll": true, "get": true, "getAt": true, "getOrDefault": true, "getOrElse": true, "getOrNull": true, "join": true,
	"joinToString": true, "toList": true, "toSet": true, "toArray": true, "toTypedArray": true, "first": true, "last": true,
	"firstOrNull": true, "lastOrNull": true, "startsWith": true, "endsWith": true, "toString": true, "trim": true,
	"toUpperCase": true, "toLowerCase": true, "uppercase": true, "lowercase": true, "capitalize": true, "split": true,
	"tokenize": true, "length": true, "equals": true, "matches": true, "substring": true, "indexOf": true, "lastIndexOf": true,
	"plus": true, "minus": true, "inject": true, "sum": true, "groupBy": true, "toInteger": true, "toBoolean": true,
	"asBoolean": true, "isBlank": true, "isNotBlank": true, "orEmpty": true, "hashCode": true,
	// Round 4, N-3 (each gives a new value: Groovy's toSorted, take and drop,
	// Kotlin's sorted, distinct and withIndex, a stream, a number). Not
	// reversed: Java 21's List.reversed() is a view a later call changes
	// through.
	"toSorted": true, "stream": true, "withIndex": true, "take": true, "drop": true, "sorted": true, "distinct": true,
	"toInt": true, "toLong": true, "isNumber": true, "isInteger": true,
}

// gradleSettingsArgCall: a held name passed to a call of the method m (the
// callee's last segment, gradleCalleeFacts) changes nothing it holds: the
// settings' own calls that read a name (include, file, project, ..) and the
// reads (gradleSettingsReadCalls).
func gradleSettingsArgCall(m string) bool {
	switch m {
	case "include", "includeFlat", "includeBuild", "file", "files", "project", "findProject", "println", "print", "uri",
		"File", "hasProperty":
		return true
	}
	return gradleSettingsReadCalls[m]
}

// gradleSettingsSelfCalls are the read calls whose result is their
// receiver itself (Groovy's each and eachWithIndex): one is a read only where
// its value is not taken (gradleSettingsStmtStart; round 4 of the review of
// 0.29.315 to 0.29.322, N-1: def m = mods.each { }; m.remove('c')).
var gradleSettingsSelfCalls = map[string]bool{"each": true, "eachWithIndex": true}

// gradleSettingsCallUse: the occurrence of a name at k, whose call chain
// rest is written in the token at at (k itself, or the name after a
// separate ?. or *.), is a use through which a list or map it holds may be
// changed or reach another name: a call that is not a read
// (gradleSettingsReadCalls), or a self-returning read whose value is taken.
// Not a call (a property read): no use; a write is a plain or literal
// write's (round 4, N-1).
func gradleSettingsCallUse(toks []gradleTok, k, at int, rest string) bool {
	if !gradleSettingsCallAt(toks, at) {
		return false
	}
	m := rest[strings.LastIndexByte(rest, '.')+1:]
	if !gradleSettingsReadCalls[m] {
		return true
	}
	return gradleSettingsSelfCalls[m] && !gradleSettingsStmtStart(toks, k)
}

// gradleSettingsStmtStart: the token at k begins a statement (after a line
// end or ';', a brace, a control construct's closing parenthesis, a
// closure's "->" or an else), so the value of the expression it begins is
// not taken by an assignment, an argument or an operator. A statement that
// ends a closure gives the closure's value; such a closure's result taken
// again (def f = { mods.each { } }; f().remove(..)) is not followed
// (accepted: no settings file of the corpora has the shape).
func gradleSettingsStmtStart(toks []gradleTok, k int) bool {
	if k == 0 {
		return true
	}
	p := toks[k-1]
	switch {
	case p.kind == 'n':
		return true
	case p.kind == 'p' && (p.text == "{" || p.text == "}" || p.text == ")"):
		return true
	case p.kind == 'p' && p.text == ">" && k >= 2 && toks[k-2].kind == 'p' && toks[k-2].text == "-":
		return true
	case p.kind == 'i' && p.text == "else":
		return true
	}
	return false
}

// gradleSettingsBareUse: a plain name at k, which no declaration or plain
// write sets, is used where a list or map it holds may be changed or reach
// another name (round 4 of the review of 0.29.315 to 0.29.322, N-1: [mods],
// (mods), mods as List, a ternary, mods.&remove, mods::remove, def m = mods,
// { -> mods }, inject(mods), [l: mods], lst = mods): anything but the
// receiver of a call after a separate ?. or *. (gradleSettingsCallUse), or a
// whole argument of include, includeFlat, file, project, println or print
// (arg, callee: the scan's argument reading). An argument of a read call is
// a use (mods.inject(mods)). method: the callee's last segment
// (gradleCalleeFacts). forHead: the name is inside a for loop's
// parentheses.
func gradleSettingsBareUse(toks []gradleTok, k int, arg bool, method string, forHead bool) bool {
	j := k + 1
	// A chain continued on the next line (mods NEWLINE .size(); round 5 of
	// the review of 0.29.315 to 0.29.323, U-8: Gradle 9.9.3 reads a and b,
	// WB/fix12/or/oracle-a.txt u8_read_over_newline), as scanRenames'
	// chained arm reads it. Each line end is skipped by the one name
	// before it: linear.
	for j < len(toks) && toks[j].kind == 'n' {
		j++
	}
	if j < len(toks) && toks[j].kind == 'p' && (toks[j].text == "?" || toks[j].text == "*") {
		j++
	}
	if j+1 < len(toks) && toks[j].kind == 'p' && toks[j].text == "." && toks[j+1].kind == 'i' {
		return gradleSettingsCallUse(toks, k, j+1, toks[j+1].text)
	}
	// The right side of in ('a' in mods, x !in mods) reads it (round 5, R-7:
	// Gradle 9.9.3 reads a and b, WB/r5-R/or-r2.txt F13). Not in a for
	// loop's header (round 6 of the review of 0.29.315 to 0.29.324, V-1: for
	// (e in cfg) { e.value = .. }, e.setValue(..), a brace-less body,
	// e.with { value = .. }; Gradle 9.9.3 reads a/z.gradle, WB/r6-V/or-v1.txt
	// V24 to V26, or-v3.txt X11; in no settings file of the corpus): the
	// loop gives each entry to a name its body may write through, a use.
	if !forHead && k > 0 && toks[k-1].kind == 'i' && toks[k-1].text == "in" && (k+1 >= len(toks) || toks[k+1].kind != 'p' || toks[k+1].text != "[") {
		return false
	}
	if arg {
		switch method {
		case "include", "includeFlat", "file", "project", "println", "print":
			n := k + 1
			if n >= len(toks) || toks[n].kind == 'n' || toks[n].kind == 'p' && (toks[n].text == "," || toks[n].text == ")" || toks[n].text == "}") {
				return false
			}
		}
	}
	return true
}

// gradleSettingsDelegateRead: the declaration at k (val n: T ..) is a
// Kotlin delegate with no argument (val n: String by settings, by extra),
// which reads the name and sets nothing (round 4, N-3; Gradle 9.9.3,
// WB/r4-N/or-n1F.txt F02, F13). by extra("x") sets it and by lazy { } holds
// a value of its own: not a read. steps counts the tokens read, which the
// caller charges.
func gradleSettingsDelegateRead(toks []gradleTok, k int) (read bool, steps int) {
	if k+1 >= len(toks) || toks[k+1].kind != 'p' || toks[k+1].text != ":" {
		return false, 0
	}
	for j := k + 2; j < len(toks) && steps <= gradleParamTokens; j++ {
		steps++
		t := toks[j]
		if t.kind == 'i' && t.text == "by" {
			if j+1 >= len(toks) || toks[j+1].kind != 'i' || (toks[j+1].text != "settings" && toks[j+1].text != "extra") {
				return false, steps
			}
			n := j + 2
			return n >= len(toks) || toks[n].kind == 'n' || toks[n].kind == 'p' && toks[n].text == "}", steps
		}
		if t.kind != 'i' && !(t.kind == 'p' && (t.text == "<" || t.text == ">" || t.text == "?" || t.text == "," || t.text == ".")) {
			return false, steps
		}
	}
	return false, steps
}

// scanGString reads the ${..} expressions of an interpolated string for
// valuesMayChange (round 4 of the review of 0.29.315 to 0.29.322, N-1 and
// N-2: println "${mods.remove('c')}", "${n = 'z.gradle'}"; Gradle 9.9.3,
// WB/r4-N/or-n3.txt N24, N27): an assignment in one (any "=" but a
// comparison's, ++ or --) sets gAssign; the names of one that is not a plain
// read (one name, dotted or not, or a read call with no argument) go to
// gUses. An expression with a quote in it runs to the end of the string (its
// nested string may hold a brace), so each byte is tokenized at most once.
// Charged by the bytes and tokens read; false over the work bound.
func (s *gSettingsEval) scanGString(text string) bool {
	for i := 0; i < len(text); {
		j := strings.Index(text[i:], "${")
		if j < 0 {
			break
		}
		start, end, depth := i+j+2, len(text), 1
	scan:
		for m := start; m < len(text); m++ {
			switch text[m] {
			case '\'', '"':
				break scan
			case '{':
				depth++
			case '}':
				if depth--; depth == 0 {
					end = m
					break scan
				}
			}
		}
		expr := text[start:end]
		et := gradleTokens(expr, gradleLangOf(s.path))
		if !s.e.charge(len(expr) + len(et)) {
			return false
		}
		i = end + 1
		is := func(m int, set string) bool {
			return m >= 0 && m < len(et) && et[m].kind == 'p' && len(et[m].text) == 1 && strings.Contains(set, et[m].text)
		}
		for m, x := range et {
			switch {
			case x.kind == 's' && x.interp && strings.Contains(x.text, "${"):
				// An interpolation nested in this one, which this scan does
				// not descend into (round 5 of the review of 0.29.315 to
				// 0.29.323, R-6: "${"${n = 'z.gradle'}"}", Gradle 9.9.3
				// WB/r5-R/or-r1.txt R18, a/z.gradle; in no settings file of
				// the corpus): taken for a write.
				s.computed = true
			case x.kind == 'i' && (is(m+1, "(") || is(m+1, "{")):
				// A keyed write (set, setProperty, put, putAt, putIfAbsent,
				// setVariable) or invokeMethod, whatever its receiver and key,
				// or any call on the settings object, its ext, extra or
				// binding: the scan of writes does not run inside ${..}
				// (round 6 of the review of 0.29.315 to 0.29.324, V-2:
				// "${ext.set('n', 'z.gradle')}", Kotlin
				// "${extra.set("bn", ..)}"; Gradle 9.9.3 reads a/z.gradle,
				// WB/r6-V/or-v1.txt V01 to V04, V07, V09, V10, or-v3.txt X01,
				// X08, X09; in no settings file of the corpus). Taken for a
				// write.
				recv, call := "", x.text
				if i := strings.LastIndexByte(x.text, '.'); i >= 0 {
					recv, call = x.text[:i], x.text[i+1:]
				}
				if gradleSettingsKeyedWrites[call] || call == "invokeMethod" || recv != "" && gradleSettingsRootOnly(recv) {
					s.computed = true
				}
			case x.kind != 'p':
			case x.text == "=" && !is(m+1, "=~") && !is(m-1, "=!<>"):
				s.gAssign = true
			case (x.text == "+" || x.text == "-") && is(m+1, x.text):
				s.gAssign = true
			}
		}
		last := func() string {
			t := et[0].text
			return t[strings.LastIndexByte(t, '.')+1:]
		}
		// A literal: a plain string or a number.
		lit := func(m int) bool {
			x := et[m]
			return x.kind == 's' && !(x.interp && strings.Contains(x.text, "$")) || x.kind == 'i' && x.text[0] >= '0' && x.text[0] <= '9'
		}
		// A read call whose arguments are literals ("${mods.join(', ')}"),
		// and a literal index ("${mods[0]}"), are reads too (round 5, R-7:
		// Gradle 9.9.3 reads a and b, WB/r5-R/or-r2.txt F03, F05).
		// n: the expression's tokens without the closing brace that an
		// expression run to the string's end (a quote in it) still holds.
		n := len(et)
		if end == len(text) && n > 0 && is(n-1, "}") {
			n--
		}
		litArgs := n >= 3 && et[0].kind == 'i' && is(1, "(") && is(n-1, ")")
		for m := 2; litArgs && m < n-1; m++ {
			litArgs = lit(m) || is(m, ",")
		}
		if n == 1 && et[0].kind == 'i' ||
			litArgs && gradleSettingsReadCalls[last()] && !gradleSettingsSelfCalls[last()] ||
			n == 4 && et[0].kind == 'i' && !strings.Contains(et[0].text, ".") && is(1, "[") && lit(2) && is(3, "]") {
			continue
		}
		for _, x := range et {
			if x.kind == 'i' {
				root, _ := gradleSettingsRoot(x.text)
				s.gUses = append(s.gUses, root)
			}
		}
	}
	return true
}

// gradleSettingsNotCalls are the words before a "(" or a name that begin
// no call (a control construct, a declaration, an operator word).
var gradleSettingsNotCalls = map[string]bool{
	"if": true, "for": true, "while": true, "switch": true, "catch": true, "synchronized": true, "when": true, "return": true,
	"in": true, "else": true, "assert": true, "throw": true, "case": true, "new": true, "as": true, "instanceof": true, "is": true,
}

// gradleSettingsLiteralWriteAt: the string at k names what a write sets:
// the first argument of set, setProperty, put, putAt, putIfAbsent or
// setVariable, a subscript assigned (x['n'] = .., x['n'] += ..) or a
// quoted property assigned (x.'n' = ..).
func gradleSettingsLiteralWriteAt(toks []gradleTok, k int) bool {
	is := func(j int, text string) bool {
		return j >= 0 && j < len(toks) && toks[j].kind == 'p' && toks[j].text == text
	}
	assignAt := func(j int) bool { return gradleAssignAt(toks, j) }
	switch {
	case k >= 2 && is(k-1, "(") && toks[k-2].kind == 'i':
		m := toks[k-2].text
		switch m[strings.LastIndexByte(m, '.')+1:] {
		case "set", "setProperty", "put", "putAt", "putIfAbsent", "setVariable":
			return true
		}
	case is(k-1, "[") && is(k+1, "]"):
		return assignAt(k + 2)
	case is(k-1, "."):
		return assignAt(k + 1)
	}
	return false
}

// gradleCallee is what the scan of writes reads of the name of the call a
// plain name is passed to: last, the method (the last segment); root, the
// settings chain's root (gradleSettingsRoot) when a method follows it, ""
// otherwise (cfg.each: cfg; settings.ext.cfg.toSorted: cfg; include: "");
// argCall, the method changes nothing a name passed to it holds
// (gradleSettingsArgCall); read, it is a read (gradleSettingsReadCalls).
// The two lookups hash the method's bytes, so they too are made once.
type gradleCallee struct {
	last, root    string
	argCall, read bool
}

// gradleCalleeFacts reads the callee's facts once (round 7 of the review of
// 0.29.315 to 0.29.325, Q7-1: the scan read them again for every argument,
// gradleSettingsRoot over the whole root-word prefix and the method found
// from the end of the text, O(len(callee) x arguments) and uncharged:
// settings.settings...each(a, a, ..) of 220 KB took 3.4 s, 1.32 MB 120 s).
// steps: the bytes the reads passed over, which the caller charges.
func gradleCalleeFacts(text string) (c gradleCallee, steps int) {
	i := strings.LastIndexByte(text, '.')
	c.last = text[i+1:]
	c.argCall, c.read = gradleSettingsArgCall(c.last), gradleSettingsReadCalls[c.last]
	steps = 3 * (len(text) - i) // the method found, then hashed twice
	root, rest := gradleSettingsRoot(text)
	if rest != "" {
		c.root = root
		steps += len(text) - len(rest)
	} else {
		steps += len(text)
	}
	return c, steps
}

// gReadMark is a read call's closure the scan of writes is in (Y-1, Y-2):
// root, the read call's receiver's root; up, the read closure around it
// (nil none). A write in it may change an entry of every root up the
// chain (valuesMayChange walks each mark once).
type gReadMark struct {
	root string
	up   *gReadMark
}

// gradleIncDecAt: the tokens at j and j+1 are ++ or -- (Y-2: it.value++).
func gradleIncDecAt(toks []gradleTok, j int) bool {
	return j >= 0 && j+1 < len(toks) && toks[j].kind == 'p' && toks[j+1].kind == 'p' &&
		(toks[j].text == "+" && toks[j+1].text == "+" || toks[j].text == "-" && toks[j+1].text == "-")
}

// gradleClosureArrow: the position of the "->" ending the parameter list of
// the closure whose "{" is at k ({ acc, e -> }, { Map.Entry e -> }, { e =
// null -> }, Kotlin { (k, v) -> }), -1 when none is written within
// gradleParamTokens. steps: the tokens read, which the caller charges. The
// scan ends at the first token no parameter list holds ("{" among them), so
// the scans of two closures never overlap.
func gradleClosureArrow(toks []gradleTok, k int) (arrow, steps int) {
	for j := k + 1; j+1 < len(toks) && steps <= gradleParamTokens; j++ {
		steps++
		t := toks[j]
		switch {
		case t.kind == 'p' && t.text == "-" && toks[j+1].kind == 'p' && toks[j+1].text == ">":
			return j, steps
		case t.kind == 'i', t.kind == 'n':
		case t.kind == 'p' && len(t.text) == 1 && strings.Contains(",():<>?.=[]", t.text):
		default:
			return -1, steps
		}
	}
	return -1, steps
}

// gradleLiteralWord: the word is a number, true, false or null (a value,
// never a name).
func gradleLiteralWord(w string) bool {
	return w != "" && w[0] >= '0' && w[0] <= '9' || w == "true" || w == "false" || w == "null"
}

// gradleAssignAt: the token at j begins an assignment: "=" (not "==" or
// "=~") or a compound one (+=, -=, ..).
func gradleAssignAt(toks []gradleTok, j int) bool {
	is := func(j int, text string) bool {
		return j >= 0 && j < len(toks) && toks[j].kind == 'p' && toks[j].text == text
	}
	if is(j, "=") {
		return !is(j+1, "=") && !is(j+1, "~")
	}
	return j < len(toks) && toks[j].kind == 'p' && len(toks[j].text) == 1 && strings.Contains("+-*/%|&^?", toks[j].text) && is(j+1, "=")
}

// gradleSettingsCallAt: the name at k is called: a "(" or a closure's "{"
// follows it, or an argument of a command expression (a string or a name).
func gradleSettingsCallAt(toks []gradleTok, k int) bool {
	if k+1 >= len(toks) {
		return false
	}
	n := toks[k+1]
	return n.kind == 's' || n.kind == 'i' || (n.kind == 'p' && (n.text == "(" || n.text == "{"))
}

// gradleSettingsDeclAt: the plain name at k is declared (def n = ..,
// String n = .., val n: T = .., List<String> n = .., String[] n = ..).
// A type's arguments are read within gradleParamTokens; steps counts the
// tokens read back, which the caller charges.
func gradleSettingsDeclAt(toks []gradleTok, k int) (decl bool, steps int) {
	if k < 1 || k+1 >= len(toks) || toks[k+1].kind != 'p' {
		return false, 0
	}
	switch n := toks[k+1].text; {
	case n == ":":
	case n == "=" && !(k+2 < len(toks) && toks[k+2].kind == 'p' && (toks[k+2].text == "=" || toks[k+2].text == "~")):
	default:
		return false, 0
	}
	j := k - 1
	if j >= 1 && toks[j].kind == 'p' && toks[j].text == "]" && toks[j-1].kind == 'p' && toks[j-1].text == "[" {
		j -= 2
	}
	if j >= 0 && toks[j].kind == 'p' && toks[j].text == ">" {
		depth := 0
		for ; j >= 0 && steps <= gradleParamTokens; j-- {
			steps++
			t := toks[j]
			if t.kind == 'p' && t.text == ">" {
				depth++
			} else if t.kind == 'p' && t.text == "<" {
				if depth--; depth == 0 {
					break
				}
			} else if t.kind != 'i' && !(t.kind == 'p' && (t.text == "," || t.text == "?" || t.text == "[" || t.text == "]")) {
				return false, steps
			}
		}
		if j < 0 || depth != 0 {
			return false, steps
		}
		j--
	}
	if j < 0 || toks[j].kind != 'i' {
		return false, steps
	}
	return gradleModifiers[toks[j].text] || gradleTypeWord(toks[j].text), steps
}

// gradlePlainWriteAt: the token at k is the target of a plain "=" (n = ..,
// v.f = ..), not a declaration (def n = .., String n = ..), a comparison
// (==, =~) or a project's file name or directory (p.buildFileName = ..,
// which consume decides).
func gradlePlainWriteAt(toks []gradleTok, k int) bool {
	if k+1 >= len(toks) || toks[k+1].kind != 'p' || toks[k+1].text != "=" {
		return false
	}
	if k+2 < len(toks) && toks[k+2].kind == 'p' && (toks[k+2].text == "=" || toks[k+2].text == "~") {
		return false
	}
	if k > 0 && toks[k-1].kind == 'i' && gradleModifiers[toks[k-1].text] {
		return false
	}
	t := toks[k].text
	return !gradleNamesAFile(t[strings.LastIndexByte(t, '.')+1:])
}

// gradleSettingsMayMoveFiles: the settings tokens hold an apply (any
// spelling, as gradleSettingsOverridePlugins), a script evaluated in the
// settings' binding (evaluate(..): round 5 of the review of 0.29.315 to
// 0.29.323, R-3, evaluate("n = 'z.gradle'"), Gradle 9.9.3
// WB/r5-R/or-r34.txt R56) or a return; one charged pass (over the bound:
// yes).
func gradleSettingsMayMoveFiles(e *gEval, toks []gradleTok) bool {
	if !e.charge(len(toks)) {
		return true
	}
	for _, t := range toks {
		if t.kind != 'i' {
			continue
		}
		if t.text == "return" {
			return true
		}
		for _, seg := range strings.Split(t.text, ".") {
			if seg == "apply" || strings.HasPrefix(seg, "apply(") || seg == "evaluate" {
				return true
			}
		}
	}
	return false
}

// includedBuildLogic: an included build (includeBuild, at the top or in
// pluginManagement) is the repository's own code, and a plugin it builds
// is applied by id. Its precompiled script plugins run where they are
// applied, as buildSrc's do; any other plugin of it is build logic the
// reader does not run (review 47, O6).
func (e *gEval) includedBuildLogic(toks []gradleTok) {
	for i, t := range toks {
		if t.kind != 'i' || (t.text != "includeBuild" && !strings.HasSuffix(t.text, ".includeBuild")) {
			continue
		}
		e.buildLogic = true
		args := toks[i+1:]
		if len(args) > 0 && args[0].kind == 'p' && args[0].text == "(" {
			args = args[1:]
		}
		rel, ok, steps := gradleIncludedBuildDirSteps(args)
		if !e.charge(steps) {
			return // past the work bound (e.over): the evaluation ends
		}
		if !ok {
			e.includeUnread = true
			continue // a directory the reader cannot work out: its plugins are unknown code
		}
		dir := filepath.Join(e.root, filepath.FromSlash(rel))
		if e.included[dir] {
			continue // the same spelling: resolved once
		}
		entries, key, ok := e.t.gradleList(dir)
		if !ok {
			// Absent from the clone (Flutter's SDK), refused or past the
			// work bound: its plugins are unknown code too (0.29.318).
			e.includeUnread = true
			continue
		}
		if key == "" || e.included[key] {
			continue // once per directory (review 48, B3)
		}
		if e.included == nil {
			e.included = map[string]bool{}
		}
		e.included[key], e.included[dir] = true, true
		if e.includedSettingsNested(dir) {
			e.includeNested = true
		}
		e.findScriptPlugins(dir, false)
		e.charge(1 + len(entries))
		for _, en := range entries {
			if e.over {
				return
			}
			// Its subprojects' plugins, not its own buildSrc's: those are
			// the included build's build logic, never a plugin it gives
			// (round 3, K-1: Gradle 9.9.3 declares the root's written
			// com.example.x 1.0 where conv/buildSrc has a script of that
			// name, WB/r3-K/out/oracle-k1.txt k05).
			if en.IsDir() && !strings.HasPrefix(en.Name(), ".") && en.Name() != "buildSrc" {
				e.findScriptPlugins(filepath.Join(dir, en.Name()), false)
			}
		}
	}
}

// includedSettingsNested says whether the included build at dir may hold a
// precompiled script plugin deeper than includedBuildLogic's one-level
// search looks (round 7, Z-4; the whole-branch review of 0.29.315 to
// 0.29.326, round 8, B8-3 and B8-4): its settings move a project out of
// its directory or include a build of their own (gradleSettingsMoveProjects),
// a settings file there is not read (a link out of the clone; too large,
// which the resolver notes, as buildLogicClasspath's read of buildSrc's
// build file does), or its tree holds a script plugin (src/main/groovy's
// *.gradle, src/main/kotlin's *.gradle.kts, as findScriptPlugins reads
// them) of a project two or more levels down (includedNestedScript).
// Reading the settings' includes is not needed: every project they can
// name without a projectDir lies under dir at its path, so a library
// composite including core:api with no build logic is not nested (Gradle
// 9.9.3 declares pluginManagement's version, WB/r8-B/out/oracle-p.txt
// p10, p11), and an include in an applied script is (p12).
func (e *gEval) includedSettingsNested(dir string) bool {
	for _, n := range []string{"settings.gradle", "settings.gradle.kts"} {
		path := filepath.Join(dir, n)
		if _, ok := e.t.gradleFile(path); !ok {
			if e.t.gradleExists(path) {
				return true
			}
			continue
		}
		content, ok := e.t.content(path)
		if !ok || gradleSettingsMoveProjects(e, content) {
			return true
		}
	}
	return e.includedNestedScript(dir)
}

// gradleIncludedBuildDirSteps: the directory an includeBuild argument names,
// relative to the settings' directory, when it is written as a literal:
// 'x', file('x'), "$rootDir/x" or "${rootDir}/x", rootDir.resolve("x"),
// new File(rootDir, 'x') or Kotlin's File(rootDir, "x") (settingsDir for
// rootDir alike; review of 0.29.318, round 1, R1-1 named the spellings, and
// round 4 of the review of 0.29.315 to 0.29.322, O-1: they were taken for
// unreadable includes, so a root's written plugin version was withheld and
// a child's right row dropped, where Gradle 9.9.3 declares both,
// WB/r4-O/out/oracle-o2.txt p1y, p2y, p7y). Anything else, and an absolute
// path, is not known (false). One resolver (SR-17).
//
// The form must be the whole argument (round 5, S-1): the next token ends
// it (gradleIncludedArgEnd). A form followed by more, as
// file('gradle').toPath().resolve('plugins').toFile(),
// rootDir.resolve("gradle").resolve("plugins") or 'gradle' + '/plugins',
// names another directory, and reading its prefix took gradle/ for the
// included build: a phantom root row where its script plugin is gradle/
// plugins' own, and a root's published row dropped where the wrong
// directory held a script of that id (Gradle 9.9.3,
// WB/r5-S/out/oracle-s1.txt s01 to s04, s06, s13). After a File (file(..),
// rootDir.resolve(..), new File(..), File(..)) the accessors that name the
// same directory (canonicalPath, canonicalFile, absolutePath, absoluteFile,
// path) and parentFile (the directory above; never the settings' own) are
// followed, as Gradle reads them (s05, s12).
//
// Round 6 (W-1): java.io.File keeps "." and ".." segments, and
// getParentFile strips only the last segment, so new File(rootDir,
// 'x/plugins/.').parentFile is x/plugins, not x (Gradle 9.9.3,
// WB/r6-W/out/oracle-w.txt w01 to w05, w09; Kotlin File(..) and
// rootDir.resolve(..) alike); file(..) normalises first (w06). A "." or ".."
// segment in a Java File form's literal followed by .parentFile is not
// known (false): the root's row withheld, never the wrong directory's.
//
// steps: the accessors read, which the caller charges (round 6, X-1:
// 200,000 .parentFile accessors in one dotted token were charged as one
// token).
func gradleIncludedBuildDirSteps(args []gradleTok) (string, bool, int) {
	lit := func(t gradleTok) (string, bool) {
		if t.kind != 's' {
			return "", false
		}
		text := t.text
		if t.interp && strings.Contains(text, "$") {
			found := false
			for _, root := range []string{"${rootDir}/", "$rootDir/", "${settingsDir}/", "$settingsDir/"} {
				if rest, ok := strings.CutPrefix(text, root); ok {
					text, found = rest, true
					break
				}
			}
			if !found || strings.Contains(text, "$") {
				return "", false
			}
		}
		if text == "" || filepath.IsAbs(filepath.FromSlash(text)) {
			return "", false
		}
		return text, true
	}
	is := func(k int, text string) bool {
		return k < len(args) && args[k].kind == 'p' && args[k].text == text
	}
	isDir := func(k int) bool {
		return k < len(args) && args[k].kind == 'i' && (args[k].text == "rootDir" || args[k].text == "settingsDir")
	}
	// file: a File form whose literal is args[at] and whose last token is
	// args[end-1]; its accessors are followed to the argument's end.
	// javaFile: the form is a java.io.File (new File, File(..),
	// rootDir.resolve), which keeps "." and ".." (W-1).
	file := func(at, end int, javaFile bool) (string, bool, int) {
		rel, ok := lit(args[at])
		if !ok {
			return "", false, 0
		}
		return gradleIncludedFileAccessors(rel, args[end:], javaFile)
	}
	switch {
	case len(args) > 0 && args[0].kind == 's':
		if !gradleIncludedArgEnd(args[1:]) {
			return "", false, 0
		}
		rel, ok := lit(args[0])
		return rel, ok, 0
	case len(args) > 3 && args[0].kind == 'i' && is(1, "(") && is(3, ")"):
		switch args[0].text {
		case "file":
			return file(2, 4, false)
		case "rootDir.resolve", "settingsDir.resolve":
			return file(2, 4, true)
		}
	case len(args) > 6 && args[0].kind == 'i' && args[0].text == "new" && args[1].kind == 'i' && args[1].text == "File" &&
		is(2, "(") && isDir(3) && is(4, ",") && is(6, ")"):
		return file(5, 7, true)
	case len(args) > 5 && args[0].kind == 'i' && args[0].text == "File" && is(1, "(") && isDir(2) && is(3, ",") && is(5, ")"):
		return file(4, 6, true)
	}
	return "", false, 0
}

// gradleIncludedArgEnd: rest, the tokens after an includeBuild argument's
// form, start where the argument ends: nothing, a line or statement end,
// or ), ",", { or } (round 5, S-1).
func gradleIncludedArgEnd(rest []gradleTok) bool {
	if len(rest) == 0 || rest[0].kind == 'n' {
		return true
	}
	if rest[0].kind != 'p' {
		return false
	}
	switch rest[0].text {
	case ")", ",", "{", "}":
		return true
	}
	return false
}

// gradleIncludedFileAccessors: rel, the directory of a File form, after
// the property accessors that follow it in rest (.canonicalPath and its
// kin name the same directory, .parentFile the one above), when the
// argument ends after them; anything else is not known (round 5, S-1).
// javaFile: a java.io.File form, which keeps its "." and ".." segments
// (it only drops empty ones: "a//b/" is a/b); getParentFile strips the
// last segment as it is written (W-1), so a .parentFile that strips a "."
// or ".." is not known, and one that strips a name is read: the rest,
// cleaned, is the directory Gradle includes (round 7, Z-6: new
// File(rootDir, './gradle/plugins/conv').parentFile is gradle/plugins,
// Gradle 9.9.3 WB/r7-Z/out/oracle-z.txt x06, WB/fix16/fx/oracle-f16.txt
// x12-x15). The settings' own directory or one above it is not known.
// steps: the accessors read, which the caller charges.
//
// Linear (round 6, X-1: filepath.Dir over the whole remaining path for
// each .parentFile was O(length x accessors), 40.5 s for 200,000 of them):
// the path is normalised once, and each .parentFile slices off its last
// segment, so each byte is passed over at most once.
func gradleIncludedFileAccessors(rel string, rest []gradleTok, javaFile bool) (string, bool, int) {
	if javaFile {
		rel = gradleJavaFilePath(filepath.ToSlash(rel))
	} else {
		rel = filepath.ToSlash(filepath.Clean(filepath.FromSlash(rel)))
	}
	steps, up := 0, false
	for len(rest) >= 2 && rest[0].kind == 'p' && rest[0].text == "." && rest[1].kind == 'i' {
		for _, seg := range strings.Split(rest[1].text, ".") {
			steps++
			switch seg {
			case "canonicalPath", "canonicalFile", "absolutePath", "absoluteFile", "path":
			case "parentFile":
				up = true
				i := strings.LastIndexByte(rel, '/')
				if last := rel[i+1:]; i < 0 || last == "." || last == ".." {
					// The settings' own directory, or a parent of x/. or
					// x/.. (java.io.File's is x, W-1).
					return "", false, steps
				}
				rel = rel[:i]
			default:
				return "", false, steps
			}
		}
		rest = rest[2:]
	}
	if !gradleIncludedArgEnd(rest) {
		return "", false, steps
	}
	rel = filepath.ToSlash(filepath.Clean(filepath.FromSlash(rel)))
	if up && (rel == "." || rel == ".." || strings.HasPrefix(rel, "../")) {
		return "", false, steps // the settings' own directory or above it
	}
	return rel, true, steps
}

// gradleJavaFilePath is p as java.io.File keeps it on a Unix system: runs
// of "/" made one and a trailing "/" dropped; "." and ".." kept.
func gradleJavaFilePath(p string) string {
	if !strings.Contains(p, "//") && !strings.HasSuffix(p, "/") {
		return p
	}
	var out strings.Builder
	out.Grow(len(p))
	for i := 0; i < len(p); i++ {
		if p[i] == '/' && (i+1 == len(p) || p[i+1] == '/') {
			continue
		}
		out.WriteByte(p[i])
	}
	return out.String()
}

type gSettingsEval struct {
	// renameScan: renamesAnywhere's answer for this file, once (0 not yet,
	// 1 renames, -1 none); fileNames: the token positions that mention a
	// build-file name or a project directory (fileNamedOutside).
	renameScan int
	fileNames  []int
	// plainWrites: the token positions of plain writes (gradlePlainWriteAt),
	// found in the same pass; held: the names the walk's assignments set
	// (the first segment) and its loops bind. valuesMayChange reads both.
	plainWrites []int
	held        map[string]bool
	// The rest of what valuesMayChange reads, found in the same pass
	// (round 3, J-1 to J-3): applied, the plainWrites and decls positions
	// of statements the walk's assignment arm applied (markApplied); decls,
	// the positions of declared names (def n, String n, val n: T,
	// List<String> n: gradleSettingsDeclAt); litWrites, the names a
	// literal-named write gives (x.set('n', ..), setProperty('n', ..),
	// x['n'] = .., x.'n' = ..: gradleSettingsLiteralWriteAt), litAll one of
	// them interpolated; calls, the receivers of a call that is not a read
	// (gradleSettingsReadCalls); args, the names passed to a call that is
	// neither a read nor one of the settings' own (gradleSettingsArgCall).
	// Each is at most one entry a token.
	applied   map[int]bool
	decls     []int
	litWrites []string
	litAll    bool
	calls     []string
	args      []string
	// Round 4 of the review of 0.29.315 to 0.29.322 (N-1 to N-3): uses,
	// the names of occurrences through which a list or map may be changed
	// or reach another name (gradleSettingsContainerUse: any occurrence but
	// a read call's receiver, the source of a loop at a statement's start,
	// an argument of include, includeFlat, file, project, println or
	// print); gUses, the names in an interpolated string's ${..} other than
	// a plain read; gAssign, an assignment inside one. containers, the
	// names the walk's assignments gave a list or a map; scalars and
	// notScalar, the names they gave only strings (a call on one, or one
	// passed to a call, changes nothing it holds) and the names given
	// anything else or bound by a loop. Each list is at most one entry a
	// token, each map one a statement the walk charged.
	uses       []string
	gUses      []string
	gAssign    bool
	containers map[string]bool
	scalars    map[string]bool
	notScalar  map[string]bool
	// Round 5 of the review of 0.29.315 to 0.29.323 (R-1 to R-6): computed,
	// a write whose name the reader cannot read or the settings object
	// reaching another name (gradleSettingsComputedAt), or an interpolation
	// nested in another's ${..}; entryWrites, the roots of a held list or
	// map changed through an entry or a chained call's result (a write or a
	// setter in the closure of a read call on it, cfg.find { }.value = ..).
	// At most one entry a token. entryMarks, the read closures a write in
	// them may change an entry of (round 7 of the review of 0.29.315 to
	// 0.29.325, Y-1, Y-2: each with the read closures around it, gReadMark).
	computed    bool
	entryWrites []string
	entryMarks  []*gReadMark
	// stmtLo, stmtHi: the statement walk is dispatching; consumed: the
	// fileNames positions of statements the evaluator applied
	// (dropUntrustedNames).
	stmtLo, stmtHi int
	consumed       map[int]bool
	// overrides: the fileNames positions of an applied
	// rootProject.buildFileName, which overrides an earlier decided
	// project(':').buildFileName (round 5 of the review of 0.29.315 to
	// 0.29.323, R-8). The children loop needs no mark: beside a decided
	// name it is never read (fileNamedOutside), so its mention stays
	// unconsumed.
	overrides map[int]bool
	// nameUndecided: a build-file name assignment ran with a value the
	// reader could not decide (a later run of a statement whose mention an
	// earlier run consumed; round 13, R13-2). read317: a statement 0.29.316
	// did not read but marked (rootProject.buildFileName, the children loop)
	// was read; if the settings are untrusted, its mark is set
	// (dropUntrustedNames; round 19, R19-2).
	nameUndecided, read317 bool
	// buildscriptScanned: the settings' buildscript bodies scanned, by
	// their first token (R24-3).
	buildscriptScanned map[int]bool
	e                  *gEval
	x                  *gradleIndex
	path               string
	vars               map[string]gVal // settings ext and locals
	// created: the catalogues the settings create by name, each read or
	// not (gCreatedCatalogue); defaultSet, defaultName:
	// defaultLibrariesExtensionName was set, to that name ("" when not
	// known). applyDefaultName reads them.
	created     map[string]*gCreatedCatalogue
	defaultSet  bool
	defaultName string
	// conventionSet, conventionName: its .convention(..), the name when
	// none is set.
	conventionSet  bool
	conventionName string
	// Round 8 of the review of 0.29.315 to 0.29.326, item 6 (the settings
	// side's loops; each shape is 0.29.316's too, WB/fix19/audit):
	// mentions, mentionsProjects' answer by statement (lo, hi), which
	// depends on no run's names, kept inside a loop's runs only (inLoop: the
	// runs under way), where a statement is read again (round 9, C9-6: a memo
	// of every statement grew with the file, 8 MB of x; at the top level);
	// listLimit, the bytes a list value may hold: the settings file's own (a
	// list that holds more repeats a list by name, [L, L] doubling at every
	// line: 555 MB for 432 bytes; it is then not known), and one value as long
	// as an interpolation gives, gradleInterpolatedLimit (round 9, A9-4: a
	// value that is not written in the file, $rootDir, a gradle.properties
	// value or a local used twice, made the answer hang on the clone path's
	// length: ["$rootDir/x"] in a 109-byte file). The doubling stops there
	// too: 432 bytes, 3,136.
	mentions  map[[2]int]bool
	inLoop    int
	listLimit int
}

// gradleSettingsPluginsKnown are the settings plugins the plan's decision D4
// takes to change no project set and no property.
var gradleSettingsPluginsKnown = map[string]bool{
	"com.gradle.develocity": true, "com.gradle.enterprise": true, "com.gradle.common-custom-user-data-gradle-plugin": true,
	"org.gradle.toolchains.foojay-resolver-convention": true, "org.gradle.toolchains.foojay-resolver": true,
}

// walk reads the settings statements of lo..hi. bind is an element of a
// literal loop (it, or a named parameter); poison: inside a condition or a
// closure the evaluator does not decide.
func (s *gSettingsEval) walk(lo, hi int, bind map[string]gVal, poison bool) {
	toks := s.x.toks
	lastIf := 0 // 1 true, -1 false, 2 unknown, 0 none
	for i := lo; i < hi; {
		if !s.e.charge(1) {
			return
		}
		tk := toks[i]
		if tk.kind == 'n' || (tk.kind == 'p' && tk.text == "}") {
			i++
			continue
		}
		stmt, end := s.stmt(i)
		if !s.chargeStmt(stmt) {
			return
		}
		s.stmtLo, s.stmtHi = i, end
		next := end
		if end < hi && toks[end].kind == 'p' && toks[end].text == "{" {
			next = s.e.blockEnd(s.path, end)
		}
		head := ""
		if len(stmt) > 0 && stmt[0].kind == 'i' {
			head = stmt[0].text
			if h, ok := strings.CutPrefix(head, "settings."); ok && strings.HasPrefix(h, "dependencyResolutionManagement") {
				// settings.dependencyResolutionManagement { }: the same
				// block (whole-chunk review round 5, G5-6: X6).
				head = h
			}
		}
		body := func() (int, int) { return end + 1, next - 1 }
		hasBody := next > end
		switch {
		case head == "if" && hasBody:
			c := s.cond(stmt[1:], bind)
			lo2, hi2 := body()
			switch c {
			case 1:
				s.walk(lo2, hi2, bind, poison)
			case 2:
				s.walk(lo2, hi2, bind, true)
			}
			lastIf = c
			if c == 0 {
				lastIf = 2
			}
			i = next
			continue
		case head == "else" && hasBody:
			lo2, hi2 := body()
			c := 1
			if len(stmt) > 1 && stmt[1].kind == 'i' && stmt[1].text == "if" {
				c = s.cond(stmt[2:], bind)
				if c == 0 {
					c = 2
				}
			}
			switch {
			case lastIf == 1:
			case lastIf == 2 || c == 2:
				s.walk(lo2, hi2, bind, true)
				lastIf = 2
			case c == 1:
				s.walk(lo2, hi2, bind, poison)
				lastIf = 1
			}
			i = next
			continue
		}
		lastIf = 0
		switch {
		case head == "include" || head == "include." || head == "settings.include":
			s.include(stmt[1:], bind, poison)
		case head == "includeFlat":
			// A sibling of the root: outside the clone's build.
		case head == "includeBuild" || head == "pluginManagement.includeBuild":
			// A build of its own (stage A finds its root by its settings).
		case strings.HasPrefix(head, "project") && len(stmt) > 1:
			s.projectAssignment(stmt, bind, poison)
		case (head == "rootProject.buildFileName" || head == "settings.rootProject.buildFileName") && len(stmt) >= 3 && stmt[1].text == "=":
			// The root project's build file by another name (review of
			// 0.29.317, round 2, R2-4; Gradle 9.9.3: main.gradle).
			if v := s.value(stmt[2:], bind); len(v) == 1 && v[0].known && !poison {
				root := s.e.projects[":"]
				root.buildFileName = v[0].s
				s.read317 = true
				s.consume(s.stmtLo, s.stmtHi)
				s.overrideAt(s.stmtLo, s.stmtHi)
			} else {
				s.e.unknownAll = true
				s.nameUndecided = true
			}
		case head == "rootProject.name" && len(stmt) >= 3 && stmt[1].text == "=":
			if v := s.value(stmt[2:], bind); len(v) == 1 && v[0].known && !poison {
				s.e.projects[":"].name = v[0].s
			}
		case head == "rootProject.projectDir" || head == "settings.rootProject.projectDir":
			// rootProject.projectDir = file('x') (review 46, H12): the root
			// project's directory moves; the build's root (its
			// gradle.properties, its settings file) does not.
			root := s.e.projects[":"]
			if len(stmt) >= 3 && stmt[1].text == "=" {
				if dir, ok := s.file(stmt[2:], bind); ok && !poison {
					root.dir = dir
					s.consume(s.stmtLo, s.stmtHi)
				} else {
					root.dirUnknown = true
					s.e.markUnknownUnder(s.e.root)
				}
			}
		case head == "gradle.ext" && hasBody, head == "ext" && hasBody:
			lo2, hi2 := body()
			s.walk(lo2, hi2, bind, poison)
		case strings.HasPrefix(head, "gradle.ext.") || strings.HasPrefix(head, "ext.") || head == "def" || head == "val" || head == "var":
			s.assignment(stmt, bind, poison)
		case (head == "gradle.allprojects" || head == "gradle.beforeProject" || head == "gradle.projectsLoaded") && hasBody:
			lo2, hi2 := body()
			s.e.hooks = append(s.e.hooks, gDeferred{file: s.path, lo: lo2, hi: hi2, poison: poison || head != "gradle.allprojects",
				notProject: head == "gradle.projectsLoaded"})
		case head == "gradle.rootProject" && hasBody:
			lo2, hi2 := body()
			// Gradle.rootProject(Action): run on the root project when it is
			// created, before any build script (review 46, M5).
			s.e.hooks = append(s.e.hooks, gDeferred{file: s.path, lo: lo2, hi: hi2, poison: poison, onlyRoot: true})
		case head == "plugins" && hasBody:
			lo2, hi2 := body()
			// The body is read on every run: charged on every run (item 6:
			// L.each { plugins { x x .. } } read it uncharged; 0.29.316's
			// too). Charged, not read once: the id's own charge on every run
			// is R27-2's, which TestCustomBuildFileRoundTwentySeven pins.
			if !s.e.charge(hi2 - lo2) {
				return
			}
			for k := lo2; k < hi2; k++ {
				// Every spelling of a request (round 7, Z-3: this.id("x")
				// version "1.0" put x on the settings' classpath unseen,
				// and the child stored pluginManagement's 2.0 where Gradle
				// 9.9.3 declares nothing, WB/r7-Z/out/oracle-z2.txt s02):
				// id by its last part, as the plain word; alias, kotlin
				// and embeddedKotlin name a plugin the reader does not read
				// here, a jar on every project's classpath as the
				// settings' buildscript classpath is (settingsClasspath:
				// a child's versionless entry is withheld).
				if !gradlePluginRequestWord(toks[k]) {
					continue
				}
				if w := toks[k].text; w != "id" && !strings.HasSuffix(w, ".id") {
					s.e.settingsClasspath = true
					continue
				}
				if k+1 < hi2 {
					// The id is read within gradleParamTokens (item 6: one
					// line of id id id .. read to its end from every id,
					// quadratic: 3 s at 400 KB; 0.29.316's too); past them
					// it is not known (unknownAll), an honest answer.
					id := ""
					for m, n := k+1, 0; m < hi2 && toks[m].kind != 'n' && n < gradleParamTokens; m, n = m+1, n+1 {
						if toks[m].kind == 's' {
							id = toks[m].text
							break
						}
					}
					if !gradleSettingsPluginsKnown[id] {
						s.e.unknownAll = true
					}
					if id != "" {
						if !s.e.charge(len(id)) {
							return // the id is hashed on every run (R27-2)
						}
						if s.e.settingsPluginIDs == nil {
							s.e.settingsPluginIDs = map[string]bool{}
						}
						s.e.settingsPluginIDs[id] = true
					}
				}
			}
		case hasBody && head == "dependencyResolutionManagement":
			lo2, hi2 := body()
			// settingsCatalogues reads the body on every run (item 6: L.each
			// { dependencyResolutionManagement { .. } }; 0.29.316's too): the
			// body charged on every run.
			if !s.e.charge(hi2 - lo2) {
				return
			}
			s.settingsCatalogues(lo2, hi2, poison)
		case strings.HasPrefix(head, "dependencyResolutionManagement."):
			// dependencyResolutionManagement.versionCatalogs { }, its
			// .create('x') { }, its .defaultLibrariesExtensionName (G3-F2,
			// G3-F5).
			if !s.e.charge(next - i) {
				return // as the block's arm (item 6)
			}
			s.settingsCatalogues(i, next, poison)
		case hasBody && (head == "pluginManagement" || head == "settings.pluginManagement"):
			lo2, hi2 := body()
			s.pluginManagement(lo2, hi2, bind, poison)
		case strings.HasPrefix(head, "pluginManagement.") || strings.HasPrefix(head, "settings.pluginManagement."):
			// pluginManagement.plugins { }, .resolutionStrategy ..: a
			// version the reader does not read gives no versionless row
			// (R29-2); nothing to record. Unlike 0.29.316, the statement
			// does not reach the default arm, so a project it includes
			// (contrived: an include inside a resolutionStrategy) leaves a
			// stray build file's reason not_a_project, not value_not_read:
			// no version or claim changes (accepted, round 31, R31-3; as
			// R24-4).
		case hasBody && head == "buildscript":
			// The settings' own classpath (round 5, R5-3). Coarse (round 6,
			// L1: add('classpath', ..) and dependencies.classpath escaped a
			// match on the word): anything but its repositories may put a
			// jar there.
			lo2, hi2 := body()
			if s.buildscriptScanned[lo2] {
				break // its answer does not change between runs (round 24, R24-3)
			}
			if s.buildscriptScanned == nil {
				s.buildscriptScanned = map[int]bool{}
			}
			// Scanned once per body, so its whole cost is one pass over the
			// file's tokens, which the index already charges (review of
			// 0.29.317, round 23, X1: a list loop ran it on every run; round
			// 24, R24-3: a per-run charge refused builds 0.29.316 read;
			// round 25, R25-2: a charge of its own is redundant).
			s.buildscriptScanned[lo2] = true
			for k := lo2; k < hi2; k++ {
				if toks[k].kind != 'i' {
					continue
				}
				if toks[k].text == "repositories" && k+1 < hi2 && toks[k+1].kind == 'p' && toks[k+1].text == "{" {
					k = s.e.blockEnd(s.path, k+1) - 1
					continue
				}
				s.e.settingsClasspath = true
				break
			}
		case hasBody && (head == "buildCache" ||
			head == "develocity" || head == "gradleEnterprise" || head == "toolchainManagement"):
			// Catalogues, repositories, caches: no project is added here.
		case len(stmt) > 0 && stmt[0].kind == 'p' && stmt[0].text == "[" && hasBody:
			s.literalLoop(stmt, end, next, bind, poison)
		case (head == "listOf" || head == "arrayOf" || head == "setOf") && hasBody:
			s.kotlinLoop(stmt, end, next, bind, poison)
		case head != "" && hasBody && (strings.HasSuffix(head, ".each") || strings.HasSuffix(head, ".forEach")):
			s.namedLoop(stmt, head, end, next, bind, poison)
		default:
			if s.mentionsProjects(i, next) {
				s.e.unknownAll = true
			}
		}
		i = next
	}
}

// stmt is the statement at i, from the index.
func (s *gSettingsEval) stmt(i int) ([]gradleTok, int) {
	x := s.x
	end := int(x.end[i])
	if end <= i {
		end = i + 1
	}
	return x.flat[x.pos[i]:x.pos[end]], end
}

// mentionsProjects: a statement the evaluator does not read that names one
// of the things that change the project set.
// Its answer is the statement's alone, so it is read once a statement
// (item 6 of round 8: L.each { foo { x x .. } } read the statement on every
// run, uncharged, 48 s at 100 KB; 0.29.316's too), and charged then.
func (s *gSettingsEval) mentionsProjects(lo, hi int) bool {
	if s.inLoop == 0 {
		// Read once: no memo (C9-6).
		s.e.charge(hi - lo)
		return gradleMentionsProjects(s.x.toks, lo, hi)
	}
	key := [2]int{lo, hi}
	if r, ok := s.mentions[key]; ok {
		return r
	}
	if s.mentions == nil {
		s.mentions = map[[2]int]bool{}
	}
	s.e.charge(hi - lo)
	r := gradleMentionsProjects(s.x.toks, lo, hi)
	s.mentions[key] = r
	return r
}

func gradleMentionsProjects(toks []gradleTok, lo, hi int) bool {
	for k := lo; k < hi && k < len(toks); k++ {
		tk := toks[k]
		if tk.kind != 'i' {
			continue
		}
		for _, w := range []string{"include", "includeFlat", "projectDir", "buildFileName", "project", "rootProject.children"} {
			if tk.text == w || strings.HasSuffix(tk.text, "."+w) || strings.HasPrefix(tk.text, w+".") || strings.HasPrefix(tk.text, w+"(") {
				return true
			}
		}
	}
	return false
}

// value is a settings expression: strings (interpolated with the settings'
// names), names, +, a list of them.
func (s *gSettingsEval) value(toks []gradleTok, bind map[string]gVal) []gVal {
	toks = gradleUnparen(toks)
	if len(toks) >= 2 && toks[0].kind == 'p' && toks[0].text == "[" && toks[len(toks)-1].text == "]" {
		// Each level is split, so each is charged (item 6 of round 8:
		// [[[ .. ]]] cost the depth squared, charged once; 0.29.316's too),
		// and the list holds at most the settings file's bytes (listLimit:
		// [L, L] doubles at every line); past them it is not known.
		if !s.e.charge(len(toks)) {
			return []gVal{{}}
		}
		var out []gVal
		size := 0
		for _, part := range gradleSplit(toks[1 : len(toks)-1]) {
			if len(part) > 0 {
				for _, v := range s.value(part, bind) {
					if size += len(v.s) + 1; size > s.listLimit {
						return []gVal{{}}
					}
					out = append(out, v)
				}
			}
		}
		return out
	}
	var sb strings.Builder
	known := true
	for _, tk := range toks {
		switch tk.kind {
		case 's':
			// The token's bytes are charged before any scan or copy (review
			// of 0.29.317, round 23, R23-1: a 4 MB literal in a list loop
			// was scanned and copied on every run, uncharged). Charged, not
			// refused by length: round 23's early return answered unknown
			// where 0.29.316 answered known (round 24, R24-1: a long plain
			// literal, an interpolation that shrinks).
			if !s.e.charge(len(tk.text)) {
				return []gVal{{}}
			}
			if !tk.interp || !strings.Contains(tk.text, "$") {
				sb.WriteString(tk.text)
				continue
			}
			v, ok := s.interpolate(tk.text, bind)
			known = known && ok
			sb.WriteString(v)
		case 'i':
			// As 0.29.316 (round 24, R24-1: round 23's early return by
			// length answered unknown where a long name holds a short
			// value). The per-run lookup cost of a long name is 0.29.316's
			// too: summary/43 section 8, item 1.
			v, ok := s.name(tk.text, bind)
			if ok && len(v) > 1 {
				return v
			}
			if !ok || len(v) != 1 || !v[0].known {
				known = false
				continue
			}
			sb.WriteString(v[0].s)
		case 'p':
			if tk.text != "+" {
				return []gVal{{}}
			}
		}
		if sb.Len() > gradleInterpolatedLimit {
			return []gVal{{}}
		}
	}
	if !known {
		return []gVal{{}}
	}
	return []gVal{{s: sb.String(), known: true}}
}

func (s *gSettingsEval) interpolate(text string, bind map[string]gVal) (string, bool) {
	var sb strings.Builder
	ok := true
	for i := 0; i < len(text); i++ {
		if text[i] != '$' || i+1 >= len(text) {
			sb.WriteByte(text[i])
			continue
		}
		var name string
		if text[i+1] == '{' {
			end := strings.IndexByte(text[i:], '}')
			if end < 0 {
				return "", false
			}
			name, i = strings.TrimSpace(text[i+2:i+end]), i+end
		} else {
			j := i + 1
			for j < len(text) && (gradleIdentPart(text[j]) || text[j] == '.') {
				j++
			}
			name, i = text[i+1:j], j-1
		}
		v, found := s.name(name, bind)
		if !found || len(v) != 1 || !v[0].known {
			ok = false
			continue
		}
		sb.WriteString(v[0].s)
		if sb.Len() > gradleInterpolatedLimit {
			// value takes a longer result for not known anyway (item 6 of
			// round 8: "$P$P.." built 1 GB inside the token first;
			// 0.29.316's too).
			return "", false
		}
	}
	return sb.String(), ok
}

// name: a loop's element, a settings variable, gradle.ext, then the build's
// gradle properties (the settings object's dynamic lookup).
func (s *gSettingsEval) name(n string, bind map[string]gVal) ([]gVal, bool) {
	if v, ok := bind[n]; ok {
		return []gVal{v}, true
	}
	if v, ok := s.vars[n]; ok {
		return []gVal{v}, true
	}
	if l, ok := s.vars["\x00list:"+n]; ok {
		// Split on every reference: charged by its bytes (item 6 of round
		// 8: a long list named on every line, 134 s at 400 KB; 0.29.316's
		// too).
		if !s.e.charge(len(l.s) + 1) {
			return nil, false
		}
		var out []gVal
		for _, part := range strings.Split(l.s, "\x00") {
			out = append(out, gVal{s: part, known: l.known})
		}
		return out, true
	}
	if bare, ok := strings.CutPrefix(n, "gradle.ext."); ok {
		v, has := s.e.gext[bare]
		return []gVal{v}, has
	}
	if n == "rootDir" || n == "settingsDir" {
		return []gVal{{s: s.e.root, known: true}}, true
	}
	if v, ok := s.e.rootProps[n]; ok {
		return []gVal{{s: v, known: true}}, true
	}
	return nil, false
}

// include is Settings.include(paths) (DefaultSettings 195-210).
func (s *gSettingsEval) include(args []gradleTok, bind map[string]gVal, poison bool) {
	args = gradleUnparen(args)
	for _, part := range gradleSplit(args) {
		if len(part) == 0 {
			continue
		}
		for _, v := range s.value(part, bind) {
			if !v.known || poison {
				if v.known {
					// An include under a condition: that directory only.
					s.e.markUnknownUnder(s.e.dirOfPath(v.s))
				} else {
					s.e.unknownAll = true
				}
				continue
			}
			s.e.include(v.s)
		}
	}
}

// include adds a path as DefaultSettings.include does: a leading colon
// dropped (removeTrailingColon), each missing element created with the
// directory of its parent AT THIS MOMENT plus its name.
func (e *gEval) include(path string) {
	path = strings.TrimPrefix(path, ":")
	parent := e.projects[":"]
	sub := ""
	for _, el := range strings.Split(path, ":") {
		sub += ":" + el
		p := e.projects[sub]
		if p == nil {
			dir := filepath.Join(parent.dir, el)
			// A project directory longer than a path can be (PATH_MAX,
			// 4096 on Linux) names nothing on disk, and a deep chain of
			// them would hold the square of its length: the build is
			// not read.
			if len(dir) > gradlePathMax || !e.charge(len(sub)+len(dir)) {
				e.over = true
				return
			}
			p = &gProject{path: sub, name: el, dir: dir, parent: parent, depth: parent.depth + 1}
			parent.children = append(parent.children, p)
			e.projects[sub] = p
		}
		parent = p
	}
}

// dirOfPath is the default directory of a project path not yet included.
func (e *gEval) dirOfPath(path string) string {
	dir := e.root
	for _, el := range strings.Split(strings.TrimPrefix(path, ":"), ":") {
		dir = filepath.Join(dir, el)
	}
	return dir
}

// projectAssignment reads project(':x').projectDir = ... and
// project(':x').buildFileName = ....
func (s *gSettingsEval) projectAssignment(stmt []gradleTok, bind map[string]gVal, poison bool) {
	// project ( ':x' ) .projectDir = value  -- tokens: project ( s ) . projectDir = ...
	if len(stmt) < 7 || stmt[0].text != "project" || stmt[1].text != "(" || stmt[2].kind != 's' || stmt[3].text != ")" {
		if s.mentionsTokens(stmt) {
			s.e.unknownAll = true
		}
		return
	}
	k := 4
	field := ""
	if stmt[k].kind == 'p' && stmt[k].text == "." && k+1 < len(stmt) && stmt[k+1].kind == 'i' {
		field, k = stmt[k+1].text, k+2
	} else if stmt[k].kind == 'i' && strings.HasPrefix(stmt[k].text, ".") {
		field, k = strings.TrimPrefix(stmt[k].text, "."), k+1
	}
	target := s.e.projects[":"+strings.TrimPrefix(stmt[2].text, ":")]
	if stmt[2].text == ":" {
		target = s.e.projects[":"]
	}
	if k >= len(stmt) || stmt[k].text != "=" {
		switch {
		case field == "setName":
			// A rename, as name = (round 4, R4-3: it keeps build.gradle).
			// No status mark: 0.29.316 set none here (round 19, R19-1).
			if target != nil {
				target.renamed = true
			}
		}
		// setBuildFileName(..): a form the reader does not read; its mention
		// stays unconsumed, so the settings are untrusted
		// (dropUntrustedNames). No status mark, as in 0.29.316 (round 19,
		// R19-1: the mark withheld buildSrc and nested builds it read).
		return
	}
	value := stmt[k+1:]
	switch field {
	case "projectDir":
		dir, ok := s.file(value, bind)
		if target == nil {
			s.e.unknownAll = true
			return
		}
		if !ok || poison {
			// Moved to a directory the reader cannot work out (review 46,
			// H13): the project's directory is not known, and the file in
			// its default directory is not read as its build file. Its
			// build file may be any file of the build: no file's status is
			// known.
			target.dirUnknown = true
			s.e.unknownAll = true
			return
		}
		target.dir = dir
		s.consume(s.stmtLo, s.stmtHi)
	case "buildFileName":
		v := s.value(value, bind)
		if target == nil || len(v) != 1 || !v[0].known || poison {
			s.e.unknownAll = true
			s.nameUndecided = true
			if target != nil && (len(v) != 1 || !v[0].known) {
				// The value is not known (A11-1). A known name under a
				// condition the reader does not decide (poison) leaves
				// the default file read, as 0.29.316 read it: a real
				// build's flavour switch (prey-android-client's
				// buildFlavor, unset: Gradle reads app/build.gradle).
				target.nameUndecided = true
			}
			return
		}
		target.buildFileName, target.name316, target.name316At = v[0].s, v[0].s, s.stmtHi
		s.consume(s.stmtLo, s.stmtHi)
	case "name":
		// A renamed project: its build file is still build.gradle, but a
		// loop over the children names its file by the new name, which the
		// reader does not follow (round 3, R3-1; childrenBuildFileName).
		s.e.unknownAll = true
		if target != nil {
			target.renamed = true
		}
	}
}

func (s *gSettingsEval) mentionsTokens(stmt []gradleTok) bool {
	for _, t := range stmt {
		if t.kind == 'i' && (strings.Contains(t.text, "projectDir") || strings.Contains(t.text, "buildFileName")) {
			return true
		}
	}
	return false
}

// file reads file('x'), new File(settingsDir|rootDir, 'x'), "$rootDir/x",
// file("$rootDir/x"): an absolute directory inside the clone.
func (s *gSettingsEval) file(toks []gradleTok, bind map[string]gVal) (string, bool) {
	var rel string
	switch {
	case len(toks) >= 4 && toks[0].kind == 'i' && (toks[0].text == "file" || toks[0].text == "settings.file") && toks[1].text == "(":
		v := s.value(toks[2:len(toks)-1], bind)
		if len(v) != 1 || !v[0].known {
			return "", false
		}
		rel = v[0].s
	case len(toks) >= 6 && toks[0].kind == 'i' && toks[0].text == "new" && toks[1].kind == 'i' && toks[1].text == "File" && toks[2].text == "(":
		parts := gradleSplit(toks[3 : len(toks)-1])
		if len(parts) != 2 || len(parts[0]) != 1 || (parts[0][0].text != "settingsDir" && parts[0][0].text != "rootDir" && parts[0][0].text != "rootProject.projectDir") {
			return "", false
		}
		v := s.value(parts[1], bind)
		if len(v) != 1 || !v[0].known {
			return "", false
		}
		rel = v[0].s
	default:
		v := s.value(toks, bind)
		if len(v) != 1 || !v[0].known {
			return "", false
		}
		rel = v[0].s
	}
	dir := rel
	if !filepath.IsAbs(dir) {
		dir = filepath.Join(s.e.root, filepath.FromSlash(rel))
	}
	dir = filepath.Clean(dir)
	if !s.e.t.within(dir) {
		return "", false
	}
	return dir, true
}

// assignment reads gradle.ext.x = .., ext.x = .., def x = ...
func (s *gSettingsEval) assignment(stmt []gradleTok, bind map[string]gVal, poison bool) {
	j := 0
	for j < len(stmt) && stmt[j].kind == 'i' && gradleModifiers[stmt[j].text] {
		j++
	}
	if j+2 > len(stmt) || stmt[j].kind != 'i' || stmt[j+1].text != "=" {
		return
	}
	name := stmt[j].text
	s.markApplied()
	isGradle := strings.HasPrefix(name, "gradle.ext.")
	bare := strings.TrimPrefix(strings.TrimPrefix(name, "gradle.ext."), "ext.")
	if s.held == nil {
		s.held = map[string]bool{}
	}
	first, _, _ := strings.Cut(bare, ".")
	s.held[first] = true // bounded by the statement, which chargeStmt charged
	rhs := stmt[j+2:]
	s.classifyHeld(first, bare == first, rhs)
	if len(rhs) == 0 {
		// x = { ... }: a closure (the statement ends at its brace); no value
		// the reader reads (review 46, H1: this indexed an empty slice).
		if isGradle {
			s.e.gext[bare] = gVal{}
		} else {
			s.vars[bare] = gVal{}
		}
		return
	}
	if len(rhs) >= 2 && rhs[0].text == "[" && rhs[len(rhs)-1].text == "]" && len(rhs) > 2 && rhs[2].kind == 'p' && rhs[2].text == ":" {
		// A map: [k: 'v', ...] gives name.k.
		for _, entry := range gradleSplit(rhs[1 : len(rhs)-1]) {
			if len(entry) < 3 || entry[1].text != ":" || (entry[0].kind != 'i' && entry[0].kind != 's') {
				continue
			}
			v := s.value(entry[2:], bind)
			val := gVal{}
			if len(v) == 1 && !poison {
				val = v[0]
			}
			if isGradle {
				s.e.gext[bare+"."+entry[0].text] = val
			} else {
				s.vars[bare+"."+entry[0].text] = val
			}
		}
		return
	}
	vals := s.value(rhs, bind)
	isList := rhs[0].kind == 'p' && rhs[0].text == "["
	if len(vals) == 1 && !isList {
		v := vals[0]
		if poison {
			v = gVal{}
		}
		if isGradle {
			s.e.gext[bare] = v
		} else {
			s.vars[bare] = v
		}
		return
	}
	// A list: kept for a loop over it.
	parts := make([]string, len(vals))
	known := !poison
	for k, v := range vals {
		parts[k], known = v.s, known && v.known
	}
	s.vars["\x00list:"+bare] = gVal{s: strings.Join(parts, "\x00"), known: known}
}

// classifyHeld records what an assignment the walk applied gives the name
// it sets (round 4 of the review of 0.29.315 to 0.29.322, N-1 and N-3): a
// list or map (a [..] literal, a Kotlin xOf(..) or a new object, or an entry
// written: name.k = ..) makes a container, whose every occurrence the scan
// of writes judges (gradleSettingsContainerUse); only strings (literals
// joined by +, or one name that is itself a string) make a scalar, which no
// call can change; anything else neither. Bounded by the statement, which
// chargeStmt charged.
func (s *gSettingsEval) classifyHeld(name string, whole bool, rhs []gradleTok) {
	if s.containers == nil {
		s.containers, s.scalars, s.notScalar = map[string]bool{}, map[string]bool{}, map[string]bool{}
	}
	strs := len(rhs) > 0
	for k, t := range rhs {
		if t.kind == 's' && k%2 == 0 || t.kind == 'p' && t.text == "+" && k%2 == 1 {
			continue
		}
		strs = false
		break
	}
	switch {
	case !whole, len(rhs) > 0 && rhs[0].kind == 'p' && rhs[0].text == "[",
		len(rhs) > 0 && rhs[0].kind == 'i' && (rhs[0].text == "new" || strings.HasSuffix(rhs[0].text, "Of")):
		s.containers[name] = true
		s.notScalar[name] = true
	case strs, len(rhs) == 1 && rhs[0].kind == 'i' && s.isScalar(rhs[0].text):
		s.scalars[name] = true
	default:
		s.notScalar[name] = true
	}
}

// isScalar: the name holds a string the settings cannot change through a
// call: a gradle.properties value the walk never assigned, or a name the
// walk's assignments gave only strings (classifyHeld), and no loop binds it.
func (s *gSettingsEval) isScalar(name string) bool {
	if s.notScalar[name] || s.containers[name] {
		return false
	}
	if s.scalars[name] {
		return true
	}
	_, prop := s.e.rootProps[name]
	return prop && !s.held[name]
}

// literalLoop: ['a', 'b'].each { include it } and with a named parameter.
func (s *gSettingsEval) literalLoop(stmt []gradleTok, end, next int, bind map[string]gVal, poison bool) {
	// stmt: [ ... ] .each   (the closure follows)
	close := -1
	depth := 0
	for k, t := range stmt {
		if t.kind == 'p' && t.text == "[" {
			depth++
		} else if t.kind == 'p' && t.text == "]" {
			depth--
			if depth == 0 {
				close = k
				break
			}
		}
	}
	if close < 0 || close+2 >= len(stmt) || stmt[close+1].text != "." || stmt[close+2].kind != 'i' || (stmt[close+2].text != "each" && stmt[close+2].text != "forEach") {
		if s.mentionsProjects(end, next) {
			s.e.unknownAll = true
		}
		return
	}
	s.loop(s.value(stmt[:close+1], bind), end, next, bind, poison)
}

func (s *gSettingsEval) namedLoop(stmt []gradleTok, head string, end, next int, bind map[string]gVal, poison bool) {
	if over := strings.TrimSuffix(strings.TrimSuffix(head, ".each"), ".forEach"); len(stmt) == 1 &&
		(over == "rootProject.children" || over == "settings.rootProject.children") {
		s.childrenBuildFileName(end, next, poison)
		return
	}
	list, ok := s.name(strings.TrimSuffix(strings.TrimSuffix(head, ".each"), ".forEach"), bind)
	if !ok || len(stmt) != 1 {
		if s.mentionsProjects(end, next) {
			s.e.unknownAll = true
		}
		return
	}
	s.loop(list, end, next, bind, poison)
}

// buildLogicClasspath: the build's buildSrc puts a runtime dependency on
// every project's classpath (implementation, api, runtimeOnly): a plugin
// there gives no marker, and whether a versionless plugins {} entry is one
// is not read (review of 0.29.317, PL5). An empty buildSrc, one of
// precompiled scripts or compileOnly dependencies, and an included build
// put nothing there (Gradle 9.9.3; round 2, R2-3). Asked once per build.
func (e *gEval) buildLogicClasspath() bool {
	if e.logicKnown {
		return e.logicClasspath
	}
	e.logicKnown = true
	if filepath.Base(e.root) == "buildSrc" {
		return false
	}
	// A plugin descriptor of buildSrc's own (round 5, R5-2).
	meta := filepath.Join(e.root, "buildSrc", "src", "main", "resources", "META-INF", "gradle-plugins")
	if fi, err := e.t.gradleStatErr(meta); err == nil && fi.IsDir() || err != nil && e.t.gradleExists(meta) {
		// A descriptor of its own, or a path there the reader may not read
		// (a link out of the clone: round 6, L3).
		e.logicClasspath = true
		return true
	}
	for _, n := range []string{"build.gradle", "build.gradle.kts"} {
		path := filepath.Join(e.root, "buildSrc", n)
		if _, ok := e.t.gradleFile(path); !ok {
			if e.t.gradleExists(path) {
				// There and not read (a link out of the clone): it may hold
				// the plugin (round 6, L3).
				e.logicClasspath = true
				return true
			}
			continue
		}
		content, ok := e.t.content(path)
		if !ok || !gradleBuildSrcAddsNoRuntime(content, gradleLangOf(n)) {
			// Not read, or a runtime dependency it may add: the plugin may
			// be on the classpath (round 3, R3-2: the burden is on "adds
			// none").
			e.logicClasspath = true
			return true
		}
	}
	return false
}

// gradleBuildSrcAddsNoRuntime: buildSrc's build file adds no runtime
// dependency: it has no dependencies block (no dependencies.<x> either), no
// configurations block, no extendsFrom, and applies no script (apply
// plugin is not a script). Its own plugins {}, repositories and compiler
// options add none. Review of 0.29.317: round 2 counted any buildSrc,
// rounds 3 and 4 found a reading of its declarations taking
// implementation(libs.x), files(..), project(..), kotlin("gradle-plugin"),
// another catalogue, apply { from } for "none" (three narrowings), so the
// rule is coarse: a dependencies block may put the plugin on the classpath,
// and the settings' version is withheld (honest; a buildSrc of compileOnly
// alone withholds too).
func gradleBuildSrcAddsNoRuntime(content string, lang gradleLang) bool {
	toks := gradleTokens(content, lang)
	for k, t := range toks {
		if t.kind != 'i' {
			continue
		}
		for _, seg := range strings.Split(t.text, ".") {
			switch seg {
			case "dependencies", "getDependencies", "configurations", "getConfigurations", "extendsFrom", "gradlePlugin",
				"sourceSets", "getSourceSets", "jar", "zipTree":
				// sourceSets, jar, zipTree: classes or resources taken from
				// elsewhere (round 6, L2).
				// Any segment, not a prefix: project.dependencies.add(..),
				// getDependencies().add(..) (round 5, R5-1); a plugin
				// buildSrc defines itself (R5-2).
				return false
			}
		}
		switch {
		case t.text == "apply" || strings.HasSuffix(t.text, ".apply"):
			next := k + 1
			if next < len(toks) && toks[next].kind == 'p' && toks[next].text == "(" {
				next++
			}
			if next >= len(toks) || toks[next].kind != 'i' || toks[next].text != "plugin" {
				return false
			}
		case t.text == "alias" || t.text == "kotlin" && k+1 < len(toks) && toks[k+1].text == "(":
			// A plugin buildSrc applies may add runtime dependencies (R5-5).
			return false
		case t.text == "id" && k+1 < len(toks):
			id := ""
			if toks[k+1].kind == 's' {
				id = toks[k+1].text
			} else if toks[k+1].text == "(" && k+2 < len(toks) && toks[k+2].kind == 's' {
				id = toks[k+2].text
			}
			if id != "" && !gradleCorePlugin(id) {
				return false // R5-5
			}
		}
	}
	return true
}

// gradlePluginReq is one statement of a plugins {} block, as written
// (0.29.317): id 'x' | id("x") | kotlin("x") | alias(libs.plugins.x) |
// `accessor`, then optionally version <expr> or .version(<expr>), then
// optionally apply false or .apply(false), which changes no declaration.
type gradlePluginReq struct {
	id       string      // the id written (kotlin("x"): org.jetbrains.kotlin.x)
	alias    string      // alias(<accessor>): the catalogue's accessor
	embedded bool        // embeddedKotlin("x"): org.jetbrains.kotlin.x at the embedded version
	accessor string      // `name`: a Kotlin DSL accessor
	version  []gradleTok // the version's expression; nil: none written
	ok       bool        // a request of one of these forms
}

// gradlePluginRequest reads a plugins {} statement: the one reader of the
// form, for the settings' pluginManagement and a project's plugins block.
func gradlePluginRequest(stmt []gradleTok) gradlePluginReq {
	var r gradlePluginReq
	i := 0
	switch {
	case len(stmt) >= 3 && stmt[0].kind == 'p' && stmt[0].text == "`":
		var name strings.Builder
		for i = 1; i < len(stmt) && !(stmt[i].kind == 'p' && stmt[i].text == "`"); i++ {
			name.WriteString(stmt[i].text)
		}
		if i >= len(stmt) {
			return r
		}
		r.accessor, i = name.String(), i+1
	case len(stmt) >= 2 && stmt[0].kind == 'i' && (stmt[0].text == "id" || stmt[0].text == "kotlin" || stmt[0].text == "alias" || stmt[0].text == "embeddedKotlin"):
		head := stmt[0].text
		var arg []gradleTok
		if stmt[1].kind == 'p' && stmt[1].text == "(" {
			depth, j := 0, 1
			for ; j < len(stmt); j++ {
				if stmt[j].kind == 'p' && stmt[j].text == "(" {
					depth++
				} else if stmt[j].kind == 'p' && stmt[j].text == ")" {
					if depth--; depth == 0 {
						break
					}
				}
			}
			if j >= len(stmt) {
				return r
			}
			arg, i = stmt[2:j], j+1
		} else if head == "id" && stmt[1].kind == 's' {
			arg, i = stmt[1:2], 2
		} else {
			return r
		}
		switch {
		case head == "alias" && len(arg) == 1 && arg[0].kind == 'i':
			r.alias = arg[0].text
		case head != "alias" && len(arg) == 1 && arg[0].kind == 's' && !strings.ContainsAny(arg[0].text, "$\\") && arg[0].text != "":
			r.id = arg[0].text
			if head == "kotlin" || head == "embeddedKotlin" {
				r.id = "org.jetbrains.kotlin." + r.id
			}
			r.embedded = head == "embeddedKotlin"
		default:
			return r
		}
	default:
		return r
	}
	// version <expr> | .version(<expr>), then apply false | .apply(false).
	for i < len(stmt) {
		dot := stmt[i].kind == 'p' && stmt[i].text == "."
		if dot {
			i++
		}
		if i >= len(stmt) || stmt[i].kind != 'i' {
			return r
		}
		word := stmt[i].text
		i++
		var expr []gradleTok
		if dot {
			if i >= len(stmt) || stmt[i].kind != 'p' || stmt[i].text != "(" {
				return r
			}
			depth, j := 0, i
			for ; j < len(stmt); j++ {
				if stmt[j].kind == 'p' && stmt[j].text == "(" {
					depth++
				} else if stmt[j].kind == 'p' && stmt[j].text == ")" {
					if depth--; depth == 0 {
						break
					}
				}
			}
			if j >= len(stmt) {
				return r
			}
			expr, i = stmt[i+1:j], j+1
		} else {
			j := i
			for j < len(stmt) && !(stmt[j].kind == 'i' && stmt[j].text == "apply") &&
				!(stmt[j].kind == 'p' && stmt[j].text == "." && j+1 < len(stmt) && stmt[j+1].kind == 'i' && stmt[j+1].text == "apply") {
				j++
			}
			expr, i = stmt[i:j], j
		}
		switch word {
		case "version":
			if r.version != nil || len(expr) == 0 {
				return r
			}
			r.version = expr
		case "apply":
			// apply false / .apply(false): declared all the same.
		default:
			return r
		}
	}
	r.ok = true
	return r
}

// pluginManagement reads the settings' pluginManagement { } block for the
// versions its plugins { } block gives (0.29.317). Its repositories and
// included builds give no version. A resolutionStrategy, a plugins
// statement the reader does not read: a resolutionStrategy, a condition or
// a call in the block, a local, or the block under a condition it could not
// decide resets the versions it gave to unknown (a listed id is then
// withheld). A plugins statement the reader does not read gives nothing:
// its id, unlisted, gives no row (R29-2; comment corrected in round 31,
// R31-2).
func (s *gSettingsEval) pluginManagement(lo, hi int, bind map[string]gVal, poison bool) {
	unsure, locals := poison, false
	toks := s.x.toks
	for i := lo; i < hi; {
		if !s.e.charge(1) {
			return
		}
		if toks[i].kind == 'n' || (toks[i].kind == 'p' && toks[i].text == "}") {
			i++
			continue
		}
		stmt, end := s.stmt(i)
		// The statement's tokens are walked whole (gradleBySettings reads a
		// local to its end), on every run of a loop around the block:
		// charged by its length (review of 0.29.317, round 26, R26-1:
		// charged 1, a list loop around a long local ran past the child's
		// CPU limit). By tokens, not chargeStmt: this arm compares only the
		// head and reads no statement's bytes (round 27: the byte part was
		// unobservable here).
		if !s.e.charge(len(stmt)) {
			return
		}
		next := end
		if end < hi && toks[end].kind == 'p' && toks[end].text == "{" {
			next = s.e.blockEnd(s.path, end)
		}
		head := ""
		if len(stmt) > 0 && stmt[0].kind == 'i' {
			head = stmt[0].text
		}
		switch {
		case head == "plugins" && next > end:
			s.pluginManagementPlugins(end+1, next-1, bind)
		case head == "repositories" || strings.HasPrefix(head, "repositories.") || head == "includeBuild" || strings.HasPrefix(head, "includeBuild("):
			// Where plugins come from, not their versions.
		case (head == "val" || head == "var" || head == "def") && gradleBySettings(stmt):
			// val v: String by settings: the settings' property v, which is
			// how the plugins block's version is read anyway (round 2, R2-2).
		case head == "val" || head == "var" || head == "def":
			// A local: a version of the plugins block may be it, not a
			// property of its name (PL7). The ids it gives stay known.
			locals = true
		default:
			// A resolutionStrategy, a condition, a call: which plugins and
			// versions the block gives is not read (PL7).
			unsure = true
		}
		i = next
	}
	if unsure || locals {
		// Every id is reset, on every run: charged (R26-1).
		if !s.e.charge(len(s.e.pmPlugins)) {
			return
		}
		for id := range s.e.pmPlugins {
			s.e.pmPlugins[id] = gPluginVersion{}
		}
	}
}

// chargeStmt charges a settings statement by its tokens and their bytes:
// one rule for every settings arm that reads a statement on each run of a
// loop around it (review of 0.29.317, rounds 22, 23, 26 and 27: the walk,
// pluginManagement and its plugins block each scanned, copied or hashed a
// statement's bytes per run while charging its token count; a 4 MB plugin
// id in a list loop cost 21 s and the child's pass, R27-1).
func (s *gSettingsEval) chargeStmt(stmt []gradleTok) bool {
	n := len(stmt)
	for _, t := range stmt {
		n += len(t.text)
	}
	return s.e.charge(n)
}

// gradleBySettings: a local delegated to the settings (val v: T by
// settings): it is the settings' property of its name.
func gradleBySettings(stmt []gradleTok) bool {
	for k := 0; k+1 < len(stmt); k++ {
		if stmt[k].kind == 'i' && stmt[k].text == "by" && stmt[k+1].kind == 'i' && stmt[k+1].text == "settings" && k+2 == len(stmt) {
			return true
		}
	}
	return false
}

// pluginManagementPlugins reads the plugins { } block of pluginManagement:
// each id's version, with the settings' names.
func (s *gSettingsEval) pluginManagementPlugins(lo, hi int, bind map[string]gVal) {
	toks := s.x.toks
	for i := lo; i < hi; {
		if !s.e.charge(1) {
			return
		}
		if toks[i].kind == 'n' || (toks[i].kind == 'p' && toks[i].text == "}") {
			i++
			continue
		}
		stmt, end := s.stmt(i)
		next := end
		if end < hi && toks[end].kind == 'p' && toks[end].text == "{" {
			next = s.e.blockEnd(s.path, end)
		}
		if !s.chargeStmt(stmt) {
			return
		}
		r := gradlePluginRequest(stmt)
		if !r.ok || r.id == "" || r.version == nil || next > end {
			// A helper (Calcite's idv(..)), an alias, an id with no
			// version: what it gives is not read, and gives no row (R29-2).
			i = next
			continue
		}
		if s.e.pmPlugins == nil {
			s.e.pmPlugins = map[string]gPluginVersion{}
		}
		v := s.value(r.version, bind)
		pv := gPluginVersion{}
		if len(v) == 1 && v[0].known && gradleIsVersion(v[0].s) {
			pv = gPluginVersion{v: v[0].s, known: true}
		}
		if prev, seen := s.e.pmPlugins[r.id]; seen && prev != pv {
			pv = gPluginVersion{}
		}
		s.e.pmPlugins[r.id] = pv
		i = next
	}
}

// childrenBuildFileName reads the one loop over the root's children the
// reader evaluates (0.29.317), the form of Gradle's own documentation and
// Spring Framework's settings:
//
//	rootProject.children.each { p -> p.buildFileName = "${p.name}.gradle" }
//	rootProject.children.forEach { it.buildFileName = "${it.name}.gradle.kts" }
//
// The body must be that one statement, the name a written string whose only
// template is ${p.name} (braced: Groovy reads "$p.name.gradle" as a chain of
// properties). Gradle runs it on the root's DIRECT children included so
// far: a grandchild, and a project included after the loop, keep the default
// name (summary/_g0lab/oracle-fixtures/0317-plugins-positional-custom.json,
// Gradle 9.9.3). Any other body leaves the project set not known, as every
// loop over the children did before.
func (s *gSettingsEval) childrenBuildFileName(end, next int, poison bool) {
	unknown := func() {
		if s.mentionsProjects(end, next) {
			s.e.unknownAll = true
		}
		if s.assignsProjectNames(end, next) {
			// A loop renaming the children (or naming their files another
			// way): a later loop does not name them by a name the reader
			// does not know (round 3, R3-1). A loop that only reads them
			// marks nothing (round 4, R4-1). No status mark: 0.29.316 set
			// none for such a loop, and its mention leaves the settings
			// untrusted anyway (round 19, R19-1).
			for _, c := range s.e.projects[":"].children {
				c.renamed = true
			}
		}
	}
	toks := s.x.toks
	lo, hi := end+1, next-1
	// One pass over the loop's body, charged (manifest-readers.md: every
	// new scan over input is charged against the work bound); the
	// children's names are set once each.
	// The bytes too, not only the tokens (review of 0.29.317, round 22,
	// R22-1): unknown()'s scan reads every identifier's text, and the
	// parameter's name is copied into two strings, on every call; a loop
	// run per element of a list with a long parameter name was uncharged
	// per byte, past the child's CPU limit.
	n := hi - lo + len(s.e.projects[":"].children)
	for k := lo; k < hi && k < len(toks); k++ {
		n += len(toks[k].text)
	}
	if !s.e.charge(n) {
		return
	}
	param := "it"
	var body []gradleTok
	for k := lo; k < hi; k++ {
		if toks[k].kind == 'n' {
			continue
		}
		if len(body) == 0 && param == "it" && toks[k].kind == 'i' && k+2 < hi && toks[k+1].text == "-" && toks[k+2].text == ">" {
			param, k = toks[k].text, k+2
			continue
		}
		body = append(body, toks[k])
	}
	if poison || len(body) != 3 || body[0].kind != 'i' || body[0].text != param+".buildFileName" ||
		body[1].kind != 'p' || body[1].text != "=" || body[2].kind != 's' {
		unknown()
		return
	}
	tmpl := "${" + param + ".name}"
	name := body[2].text
	if len(name) > gradleInterpolatedLimit {
		// The bound s.value holds the other forms' names to (SR-17; review
		// of 0.29.317, round 21, R21-1: an unbounded loop name made 2.4 GB
		// of names from a 1 MB settings file): the loop is not read.
		unknown()
		return
	}
	literal := !body[2].interp || !strings.Contains(name, "$")
	if literal {
		// A literal name for every child (it.buildFileName = 'build.gradle';
		// the corpus case r2-12d/008).
		if name == "" || strings.ContainsAny(name, "\\/") {
			unknown()
			return
		}
	} else if strings.Count(name, tmpl) != 1 {
		unknown()
		return
	} else if rest := strings.Replace(name, tmpl, "", 1); strings.ContainsAny(rest, "$\\") || rest == "" {
		unknown()
		return
	}
	for _, c := range s.e.projects[":"].children {
		if c.name == "" {
			unknown()
			return
		}
	}
	if s.renamesAnywhere() || s.fileNamedOutside(lo, hi) {
		// The settings may rename a child or move its file in a way the
		// reader does not follow: any other mention of name, any apply
		// (renamesAnywhere), a build-file name or directory outside the loop
		// (fileNamedOutside). Both loop forms, one condition. The loop is
		// then the statement the reader does not read, as in 0.29.316
		// (unknown(): the children's files withheld, none guessed). Review
		// of 0.29.317, rounds 5 to 10: every narrower opt-out (a renamed
		// mark, a reset to the default file, a literal-loop carve-out) read
		// a file Gradle does not read.
		// A child named before the loop: its body's mention is left
		// unconsumed, so dropUntrustedNames reads the settings as 0.29.316
		// did (round 15).
		unknown()
		return
	}
	// Every child's name is built (and its path joined and stat'ed) from
	// this one: charged by its length (round 21, R21-1).
	cost := len(s.e.projects[":"].children) * len(name)
	if !literal {
		for _, c := range s.e.projects[":"].children {
			cost += len(c.name) // each child's own name is copied in (R22-2)
		}
	}
	if !s.e.charge(cost) {
		return
	}
	s.consume(lo, hi)
	s.read317 = true
	for _, c := range s.e.projects[":"].children {
		if c.renamed && !literal {
			// Its file is named by its new name, which is not read: it keeps
			// the default name (round 3, R3-1; a literal name does not depend
			// on the name, round 4, R4-4).
			continue
		}
		c.buildFileName = strings.Replace(name, tmpl, c.name, 1)
	}
}

// renamesAnywhere: the settings file may rename a project, so the
// ${p.name} children loop names no child (it would name the file by a name
// the reader does not follow). Blanket (review of 0.29.317, round 7: the
// rule needed a narrowing in five rounds: blocks, subscripts, methods, an
// includeBuild window that swallowed a rename and cost O(n^2), an applied
// script, a quoted property): ANY mention of name, setName or getName (a
// word, a segment, a quoted 'name') other than the root's rootProject.name
// = .., and any apply (a script the settings apply may rename), opts out.
// The loop's own ${p.name} is inside its string and is no mention. A lost
// gain at worst (the default build.gradle, as before 0.29.317). One pass,
// charged, kept for the file.
func (s *gSettingsEval) renamesAnywhere() bool {
	if s.renameScan != 0 {
		return s.renameScan > 0
	}
	r := s.scanRenames()
	s.renameScan = -1
	if r {
		s.renameScan = 1
	}
	return r
}

// fileNamedOutside: the settings mention a build-file name or a project
// directory (buildFileName, setBuildFileName, projectDir, setProjectDir; a
// word, a segment or a quoted string) outside the loop body [lo, hi): a
// form the evaluator may not read may move a child's file, so the
// ${p.name} loop names none (review of 0.29.317, round 8, R8-1: the stray
// loop-named file was read). Blanket, as renamesAnywhere; the positions
// are found in its one pass.
func (s *gSettingsEval) fileNamedOutside(lo, hi int) bool {
	// The one pass, which finds the positions. (A pass over the work bound
	// ends the evaluation, e.over: no file of the build is claimed.)
	s.renamesAnywhere()
	for _, k := range s.fileNames {
		if k < lo || k >= hi {
			return true
		}
	}
	return false
}

func gradleNamesAFile(word string) bool {
	switch word {
	case "buildFileName", "setBuildFileName", "projectDir", "setProjectDir":
		return true
	}
	return false
}

func (s *gSettingsEval) scanRenames() bool {
	toks := s.x.toks
	if !s.e.charge(len(toks)) {
		return true
	}
	renames := false
	// For valuesMayChange (round 3, J-1 to J-3): each open bracket and the
	// call it begins ("" none), the last bracket closed and its opening,
	// the receiver of a call chained on a call's result (m.subList(..)
	// .clear(): clear's is m's), and the first token of the line (the
	// callee of a command expression).
	var opens []int
	var callee []string
	var rootAt map[int]string
	lastClose, lastOpen, lineHead := -1, -1, -1
	// Round 5 of the review of 0.29.315 to 0.29.323, R-4: marks, for each
	// open bracket, the root of the read call whose closure it is in (the
	// innermost; "" none), and openRoot, for a "(", the root of the read
	// call it begins; readRoot at readAt, the root of the read call written
	// in the token at readAt (cfg.each, ext.cfg.collect), and closeRoot at
	// closeAt, the read call whose parentheses closed there (cfg.inject(0)
	// { }). A brace opening right after either is that call's closure.
	var marks []*gReadMark
	var openRoot []string
	readRoot, closeRoot, readAt, closeAt := "", "", -1, -1
	mark := func() *gReadMark {
		if n := len(marks); n > 0 {
			return marks[n-1]
		}
		return nil
	}
	// Round 7 of the review of 0.29.315 to 0.29.325 (Y-1, Y-2; Gradle 9.9.3
	// reads a/z.gradle in each, WB/r7-Y/or-y1.txt; none in the 544 real
	// settings files of the corpus): round 6's model of a closure's
	// parameters (V-5: only a write through a parameter of the read
	// closure counted) missed every other way a parameter reaches a name:
	// an alias (def x = e; x.value = ..), a list of it ([e].each { it.value
	// = .. }), a closure or method given it (f(e)), a default value, a typed
	// alias, eachWithIndex. The broad rule of 0.29.324 is back, and wider:
	// inside a read call's closure (at any depth, through any closure
	// inside it), a dotted write, a compound one, ++ or -- on a dotted name
	// or a subscript, a subscript or a quoted property assigned, a setter,
	// a scope call on a dotted name (it.with { value = .. }), and a plain
	// name passed to a call other than the settings' own or a read
	// (gradleSettingsArgCall: f(it)) may change an entry, of the read
	// closure's root or of any read closure around it (cfg.each { e ->
	// e.each { it.value = .. } }: cfg's; gReadMark). The cost, accepted (a
	// lost gain, 0 in the corpus): a dotted write in such a closure whose
	// root is another name (mods.each { gradle.ext.seen = it }, W05) untrusts
	// the settings again, as in 0.29.324.
	//
	// The callee of the call a plain name is an argument of is read once a
	// call (gradleCalleeFacts, charged by its bytes): calleeAt, for each
	// open bracket, its callee's facts once read (facts, known); headAt, the
	// command expression's head whose facts head holds (round 7, Q7-1: the
	// callee read again for every argument, O(len(callee) x arguments),
	// uncharged; 3.4 s at 220 KB, 120 s at 1.32 MB).
	type calleeAt struct {
		facts gradleCallee
		known bool
	}
	var calleeFacts []calleeAt
	headAt, head := -1, gradleCallee{}
	// arrow: the "->" of the innermost closure's parameter list (-1 none):
	// the names before it are parameters, never a command expression's
	// arguments ({ acc, e -> .. }: e is no argument of acc), and the
	// statement after it has its own head.
	arrow := -1
	factsOf := func(text string) (gradleCallee, bool) {
		f, steps := gradleCalleeFacts(text)
		return f, s.e.charge(steps)
	}
	// Round 8 of the review of 0.29.315 to 0.29.326 (A8-1 to A8-3; Gradle
	// 9.9.3 reads a/z.gradle in each, WB/r8-A/or-a1.txt, WB/fix19/or/
	// oracle-f19.txt; none in the 544 real settings files of the corpus):
	// "given to a call" was a name right after the call's "(" or ",", or a
	// command expression's argument after the line's first word, with the
	// receiver's root read from the callee's own token. So a chain over ?.
	// or a line end (cfg?.each(f), cfg NEWLINE .each(f), cfg?.each f), a name
	// in parentheses or a ternary (cfg.each((f)), cfg.each(true ? f : null),
	// cfg.each(true ? { .. } : null)) and, in a read closure, a name given
	// to a read call over a parameter or a list ([e].each(f), e.each(f))
	// escaped. The broad rule: given, for each open bracket, a name anywhere
	// inside a call's arguments, at any depth, is given to it. root: the
	// read call's receiver's root (from the chain, readRoot; "" unknown or
	// no read call), whose entries the name may write; call: the call is
	// not one of the settings' own (gradleSettingsArgCall less the reads),
	// so in a read closure the name may write the closure's entries. A
	// command expression's arguments are given alike (cmds: the open one at
	// each bracket depth, until its line ends): a read call's after it is
	// written (cfg?.each true ? f : null), and in a read closure any call's
	// other than the settings' own after the line's first word (g true ? e
	// : null). A closure in a read call's arguments is its closure (a mark
	// of the root). O(1) a token, inside this charged pass.
	type gGiven struct {
		root string
		call bool
	}
	type gCmd struct {
		level int
		g     gGiven
	}
	var given []gGiven
	var cmds []gCmd
	cmdAt := func(level int) (gGiven, bool) {
		if n := len(cmds); n > 0 && cmds[n-1].level == level {
			return cmds[n-1].g, true
		}
		return gGiven{}, false
	}
	lastSeg := func(text string) string { return text[strings.LastIndexByte(text, '.')+1:] }
	for k, t := range toks {
		switch t.kind {
		case 'n':
			lineHead = -1
			// Round 9 (A9-2; Gradle 9.9.3 reads a/z.gradle, WB/r9-A/or-g2.txt
			// H07, H20 to H26; none in the corpus): a command's arguments go
			// on past a line that ends in a backslash or an operator (cfg.each
			// true ? NEWLINE f : null, cfg.inject 0, NEWLINE f): its command
			// stays open. Broad on purpose: any operator, so a name given
			// over a line end untrusts, never the reverse.
			if gradleLineContinues(toks, k) {
				break
			}
			for n := len(cmds); n > 0 && cmds[n-1].level >= len(opens); n-- {
				cmds = cmds[:n-1]
			}
		case 'p':
			switch t.text {
			case "(", "[", "{":
				c := ""
				if t.text == "(" && k > 0 && toks[k-1].kind == 'i' && !gradleSettingsNotCalls[toks[k-1].text] {
					c = toks[k-1].text
				}
				// What a name inside this bracket is given to (A8-1 to A8-3).
				var g, par gGiven
				parOK := len(opens) > 0 && toks[opens[len(opens)-1]].text != "{"
				if parOK {
					par = given[len(given)-1]
				}
				cmd, inCmd := cmdAt(len(opens))
				switch {
				case t.text == "{":
				case parOK:
					g = par
				case inCmd:
					g = cmd
				}
				// A call's own parentheses: a read call's (its receiver's root
				// when the chain gives one; the root it is written in is
				// otherwise kept, and the read call's own token, a name in
				// them, counts it), and in a read closure any call's but the
				// settings' own.
				switch {
				case c == "":
				case gradleSettingsReadCalls[lastSeg(c)]:
					g.call = true
					if k-1 == readAt {
						g.root = readRoot
					}
				case mark() != nil && !gradleSettingsArgCall(lastSeg(c)):
					g.call = true
				}
				given = append(given, g)
				opens, callee, calleeFacts = append(opens, k), append(callee, c), append(calleeFacts, calleeAt{})
				m, or := mark(), ""
				// A closure written as an argument inside a read call's
				// parentheses (cfg.each({ it.value = .. }), cfg.inject(0, {
				// acc, e -> .. })) is that call's closure too (V-4; Gradle
				// 9.9.3 reads a/z.gradle, WB/fix15/or/oracle-f15d.txt h05,
				// oracle-f15f.txt h07; 0.29.324 read a/a.gradle).
				argOf := ""
				if n := len(opens) - 1; t.text == "{" && n >= 1 && toks[opens[n-1]].text == "(" && toks[k-1].kind == 'p' && (toks[k-1].text == "(" || toks[k-1].text == ",") {
					argOf = openRoot[n-1]
				}
				// At any depth in a read call's arguments, or in its command
				// expression's (A8-3: cfg.each((({ .. }))), cfg.each(true ? {
				// .. } : null)).
				if t.text == "{" && argOf == "" {
					switch {
					case parOK && par.root != "":
						argOf = par.root
					case inCmd && cmd.root != "":
						argOf = cmd.root
					}
				}
				// Round 9 of the review of 0.29.315 to 0.29.327 (A9-1; Gradle
				// 9.9.3 reads a/z.gradle, WB/r9-A/or-g2.txt H28 to H30; none in
				// the 544 real settings files of the corpus): a read call's
				// closure written on the next line (cfg.each NEWLINE { },
				// cfg.each() NEWLINE { }, cfg.each \ NEWLINE { }) is its
				// closure too. b: the token before the brace, over line ends
				// and backslashes (a ";" is a line end to the tokens, so cfg.each;
				// { } counts too: more untrusted, never a wrong name). Each run
				// is walked back by the one brace after it: O(1) a token.
				b := k - 1
				for b >= 0 && (toks[b].kind == 'n' || toks[b].kind == 'p' && toks[b].text == "\\") {
					b--
				}
				switch {
				case t.text == "{" && (b == readAt || b == closeAt || argOf != ""):
					r := readRoot
					switch {
					case b == closeAt:
						r = closeRoot
					case b != readAt:
						r = argOf
					}
					m = &gReadMark{root: r, up: m}
				case t.text == "(" && k-1 == readAt:
					or = readRoot
				}
				marks, openRoot = append(marks, m), append(openRoot, or)
				if t.text == "{" {
					a, steps := gradleClosureArrow(toks, k)
					if !s.e.charge(steps) {
						return true
					}
					arrow = a
				}
			case ")", "]", "}":
				if n := len(opens); n > 0 {
					lastClose, lastOpen = k, opens[n-1]
					if t.text == ")" && openRoot[n-1] != "" {
						closeRoot, closeAt = openRoot[n-1], k
					}
					// A subscript assigned, incremented or decremented in such
					// a closure (e['value'] = .., x[k] += .., it['value']--:
					// V-4, Y-1).
					if o := opens[n-1]; t.text == "]" && marks[n-1] != nil && toks[o].text == "[" && o > 0 &&
						(toks[o-1].kind == 'i' || toks[o-1].kind == 'p' && (toks[o-1].text == ")" || toks[o-1].text == "]")) &&
						(gradleAssignAt(toks, k+1) || gradleIncDecAt(toks, k+1)) {
						s.entryMarks = append(s.entryMarks, marks[n-1])
					}
					opens, callee, calleeFacts = opens[:n-1], callee[:n-1], calleeFacts[:n-1]
					marks, openRoot, given = marks[:n-1], openRoot[:n-1], given[:n-1]
					for c := len(cmds); c > 0 && cmds[c-1].level > len(opens); c-- {
						cmds = cmds[:c-1]
					}
				}
			default:
				// A compound assignment of an entry (it.value += ..) in such
				// a closure.
				if m := mark(); m != nil && len(t.text) == 1 && strings.Contains("+-*/%|&^", t.text) &&
					k+1 < len(toks) && toks[k+1].kind == 'p' && toks[k+1].text == "=" &&
					!(k+2 < len(toks) && toks[k+2].kind == 'p' && toks[k+2].text == "=") &&
					k > 0 && toks[k-1].kind == 'i' && strings.Contains(toks[k-1].text, ".") {
					s.entryMarks = append(s.entryMarks, m)
				}
			}
			if t.text == "{" || t.text == "}" || t.text == ">" && k == arrow+1 {
				lineHead = -1
			}
		case 's':
			if gradleNamesAFile(t.text) {
				s.fileNames = append(s.fileNames, k)
			}
			if gradleSettingsLiteralWriteAt(toks, k) {
				s.litWrites = append(s.litWrites, t.text)
				s.litAll = s.litAll || (t.interp && strings.Contains(t.text, "$"))
				// A quoted property assigned in a read call's closure
				// (e.'value' = ..: Y-2).
				if m := mark(); m != nil && k > 0 && toks[k-1].kind == 'p' && toks[k-1].text == "." {
					s.entryMarks = append(s.entryMarks, m)
				}
			}
			if t.interp && strings.Contains(t.text, "${") && !s.scanGString(t.text) {
				return true
			}
		case 'i':
			if lineHead < 0 {
				lineHead = k
			}
			for _, seg := range strings.Split(t.text, ".") {
				if gradleNamesAFile(seg) || strings.HasPrefix(seg, "setBuildFileName(") || strings.HasPrefix(seg, "setProjectDir(") {
					s.fileNames = append(s.fileNames, k)
					break
				}
			}
			if gradlePlainWriteAt(toks, k) {
				s.plainWrites = append(s.plainWrites, k)
			}
			root, rest := gradleSettingsRoot(t.text)
			// A call written after a separate dot: on a call's or a
			// subscript's result (m.subList(..).clear(), m[0].clear()), safe
			// or spread (m?.removeIf { }, m*.clear()), or on the next line.
			// Its receiver is the chain's, if it has one (a bare call's
			// result has none).
			// A chain may go on after a line break.
			j, chained := k-2, k >= 2 && toks[k-1].kind == 'p' && toks[k-1].text == "."
			for chained && j >= 0 && toks[j].kind == 'n' {
				j--
			}
			if chained && j >= 1 && toks[j].kind == 'p' && (toks[j].text == "?" || toks[j].text == "*") {
				j--
				// A safe or spread call after a line end (cfg NEWLINE ?.each(f):
				// round 8, A8-1). Each run of line ends is walked back by the
				// one call after it.
				for j >= 0 && toks[j].kind == 'n' {
					j--
				}
			}
			chained = chained && j >= 0 && (j == lastClose || toks[j].kind == 'i')
			if chained {
				root, rest = "", t.text
				if r, ok := rootAt[j]; ok {
					root = r
				} else if toks[j].kind == 'i' {
					root, _ = gradleSettingsRoot(toks[j].text)
				} else if o := lastOpen; o >= 1 && toks[o-1].kind == 'i' {
					r, ok := rootAt[o-1]
					if !ok {
						var after string
						r, after = gradleSettingsRoot(toks[o-1].text)
						if after == "" && toks[o].text != "[" {
							r = ""
						}
					}
					root = r
				}
				if root != "" {
					if rootAt == nil {
						rootAt = map[int]string{}
					}
					rootAt[k] = root
				}
			}
			if root != "" && rest != "" && gradleSettingsCallAt(toks, k) && !gradleSettingsReadCalls[rest[strings.LastIndexByte(rest, '.')+1:]] {
				s.calls = append(s.calls, root)
			}
			// Round 5 (R-4): a read call's closure or parentheses follow;
			// a write through a chained call's result (cfg.find { }.value
			// = ..) is the receiver's; a write of a property or a setter
			// in a read call's closure may be one of its entries' (it.value
			// = .., e.setValue(..)).
			if root != "" && rest != "" && gradleSettingsReadCalls[rest[strings.LastIndexByte(rest, '.')+1:]] {
				readRoot, readAt = root, k
			}
			pw := gradlePlainWriteAt(toks, k)
			if chained && root != "" && pw {
				s.entryWrites = append(s.entryWrites, root)
			}
			if m := mark(); m != nil {
				call, dotted := gradleSettingsCallAt(toks, k), chained || strings.Contains(t.text, ".")
				last := t.text[strings.LastIndexByte(t.text, '.')+1:]
				if pw && dotted || call && gradleSettingsSetter(last) || call && dotted && gradleSettingsScopeCalls[last] ||
					dotted && (gradleIncDecAt(toks, k+1) || k >= 2 && gradleIncDecAt(toks, k-2)) {
					s.entryMarks = append(s.entryMarks, m)
				}
			}
			// A name given to a call (A8-1 to A8-3): a read call's receiver's
			// entries, and in a read closure the closure's, may be written.
			if !chained && !gradleLiteralWord(t.text) && !gradleSettingsNotCalls[t.text] {
				var g gGiven
				if n := len(given); n > 0 {
					g = given[n-1]
				}
				if cmd, ok := cmdAt(len(opens)); ok {
					if cmd.root != "" {
						g.root = cmd.root
					}
					g.call = g.call || cmd.call
				}
				if g.root != "" {
					s.entryWrites = append(s.entryWrites, g.root)
				}
				if m := mark(); m != nil && g.call {
					s.entryMarks = append(s.entryMarks, m)
				}
			}
			// A command expression begins (A8-1, A8-3): its arguments, to the
			// end of the line at this depth, are given to its call. Its first
			// argument may follow a backslash and a line end (round 9, A9-2:
			// cfg.each \ NEWLINE f); each run is read by the one name before
			// it, O(1) a token.
			nx := k + 1
			for nx+1 < len(toks) && toks[nx].kind == 'p' && toks[nx].text == "\\" && toks[nx+1].kind == 'n' {
				nx += 2
			}
			if nx < len(toks) && (toks[nx].kind == 's' || toks[nx].kind == 'i' && !gradleSettingsNotCalls[toks[nx].text]) {
				last := lastSeg(t.text)
				switch {
				case gradleSettingsReadCalls[last] && (rest != "" || chained):
					g := gGiven{call: true}
					if readAt == k {
						g.root = readRoot
					}
					cmds = append(cmds, gCmd{level: len(opens), g: g})
				// In a read closure, any name a name or a literal follows,
				// wherever on its line (round 9, A9-3; Gradle 9.9.3 reads
				// a/z.gradle, WB/r9-A/or-g8.txt S04 to S07, oracle-f21.txt
				// F21_mark_case_cmd; none in the corpus): after a braceless
				// if (..), else, for (..), while (..) or case ..:, and on the
				// right of an assignment (x = g e). Broad on purpose: the line's
				// first word only (0.29.327) missed each of them.
				case mark() != nil && !gradleSettingsArgCall(last) && !gradleSettingsNotCalls[t.text] &&
					!gradleModifiers[t.text] && !gradleTypeWord(t.text):
					cmds = append(cmds, gCmd{level: len(opens), g: gGiven{call: true}})
				}
			}
			// Round 5 (R-1, R-3, R-5): a write the reader cannot name, or
			// the settings object reaching another name.
			computed, steps := gradleSettingsComputedAt(toks, k, chained)
			if !s.e.charge(steps) {
				return true
			}
			s.computed = s.computed || computed
			if chained {
				break
			}
			if rest != "" {
				// A list or map called through: a call other than a read
				// (round 4, N-1: the receiver of an allow-listed read only).
				if root != "" && gradleSettingsCallUse(toks, k, k, rest) {
					s.uses = append(s.uses, root)
				}
				break
			}
			decl, steps := gradleSettingsDeclAt(toks, k)
			if !s.e.charge(steps) {
				return true
			}
			if decl {
				// A Kotlin delegate with no argument reads the name (round
				// 4, N-3: val v: String by settings, by extra); by
				// extra("x") sets it, and by lazy { } is a value of its own.
				read, steps := gradleSettingsDelegateRead(toks, k)
				if !s.e.charge(steps) {
					return true
				}
				decl = !read
			}
			if decl {
				s.decls = append(s.decls, k)
			}
			// A named argument's key (round 4, N-3: classpath group: 'x',
			// version: v names no group or version): no argument and no use.
			key := k > 0 && k+1 < len(toks) && toks[k+1].kind == 'p' && toks[k+1].text == ":" &&
				!(k+2 < len(toks) && toks[k+2].kind == 'p' && toks[k+2].text == ":") &&
				(toks[k-1].kind == 'p' && (toks[k-1].text == "(" || toks[k-1].text == "," || toks[k-1].text == "[") || k-1 == lineHead)
			// A named argument's key under a call that sets names
			// (binding.variables.putAll(n: 'z.gradle'): round 5, R-2) is
			// not judged here: that call on the binding is a write
			// (gradleSettingsComputedAt), and on a held list or map a call
			// that is not a read.
			// A plain name passed to a call: inside its parentheses (after
			// "(", "," or a spread "*"), or a command expression's argument
			// (after the line's first word, or a "," outside parentheses).
			// cf: the facts of the callee c, read once a call (Q7-1).
			arg, cf := false, gradleCallee{}
			if k > 0 && !key {
				prev := toks[k-1]
				switch top := len(opens) - 1; {
				case prev.kind == 'p' && (prev.text == "(" || prev.text == "*" || prev.text == ",") && top >= 0 && toks[opens[top]].text == "(":
					if arg = callee[top] != ""; arg {
						if !calleeFacts[top].known {
							f, ok := factsOf(callee[top])
							if !ok {
								return true
							}
							calleeFacts[top] = calleeAt{facts: f, known: true}
						}
						cf = calleeFacts[top].facts
					}
				case prev.kind == 'p' && prev.text == "," && (top < 0 || toks[opens[top]].text == "{") && lineHead >= 0,
					prev.kind == 'i' && k-1 == lineHead && !gradleSettingsNotCalls[prev.text] && !gradleModifiers[prev.text] && !gradleTypeWord(prev.text):
					arg = true
					if headAt != lineHead {
						f, ok := factsOf(toks[lineHead].text)
						if !ok {
							return true
						}
						headAt, head = lineHead, f
					}
					cf = head
				}
			}
			if arg && !cf.argCall {
				s.args = append(s.args, t.text)
				// A plain name passed to a call in a read call's closure
				// (f(it), listOf(e)): the call may write the entry (Y-1,
				// Y-2; Gradle 9.9.3 reads a/z.gradle, WB/r7-Y/or-y1.txt Y09).
				// A closure's parameters are no arguments (k < arrow).
				if m := mark(); m != nil && k > arrow && !gradleLiteralWord(t.text) {
					s.entryMarks = append(s.entryMarks, m)
				}
			}
			// A read call given a closure by name (def f = { it.value = ..
			// }; cfg.each(f), cfg.toSorted(f)): the closure may write the
			// entries (V-4, Y-2; Gradle 9.9.3 reads a/z.gradle,
			// WB/r6-V/or-v1.txt V29, WB/r7-Y/or-y1.txt Y10; in no settings
			// file of the corpus). Any read call, not only the iterations: a
			// number or a literal word is no closure (cfg.inject(0) { .. }).
			if arg && cf.root != "" && cf.read && !gradleLiteralWord(t.text) {
				s.entryWrites = append(s.entryWrites, cf.root)
			}
			top := len(opens) - 1
			forHead := top >= 0 && toks[opens[top]].text == "(" && opens[top] > 0 && toks[opens[top]-1].kind == 'i' && toks[opens[top]-1].text == "for"
			if !decl && !key && !gradlePlainWriteAt(toks, k) && gradleSettingsBareUse(toks, k, arg, cf.last, forHead) {
				s.uses = append(s.uses, root)
			}
		}
		if !renames && scanRenameAt(toks, k) {
			renames = true
		}
	}
	return renames
}

// gradleLineContinues: the line end at k follows a backslash or an operator
// (? : , + - * / % & | ^ < > = . ! ~), so the statement goes on past it
// (round 9 of the review of 0.29.315 to 0.29.327, A9-2).
func gradleLineContinues(toks []gradleTok, k int) bool {
	if k < 1 || toks[k-1].kind != 'p' || len(toks[k-1].text) != 1 {
		return false
	}
	return strings.Contains("\\?:,+-*/%&|^<>=.!~", toks[k-1].text)
}

// scanRenameAt: the token at k is a mention of a name (renamesAnywhere).
func scanRenameAt(toks []gradleTok, k int) bool {
	t := toks[k]
	switch t.kind {
	case 's':
		return t.text == "name" || t.text == "setName" // ['name'] =, ."name" =
	case 'i':
		txt := strings.TrimPrefix(t.text, "settings.")
		if txt == "rootProject.name" && k+1 < len(toks) && toks[k+1].kind == 'p' && toks[k+1].text == "=" {
			return false
		}
		if txt == "apply" || strings.HasSuffix(txt, ".apply") || strings.HasPrefix(txt, "apply(") {
			return true
		}
		for _, seg := range strings.Split(txt, ".") {
			if seg == "name" || seg == "setName" || seg == "getName" {
				return true
			}
		}
	}
	return false
}

// gradleRenameAt: the token at k assigns a project's name, build-file name
// or directory (x.name = .., name = .., +=, x.setName(..),
// x.setBuildFileName(..)); a local of the name (def name = ..) is none.
func gradleRenameAt(toks []gradleTok, k, lo int) bool {
	t := toks[k]
	field := t.text[strings.LastIndexByte(t.text, '.')+1:]
	if k > lo && toks[k-1].kind == 'i' && (toks[k-1].text == "def" || toks[k-1].text == "val" || toks[k-1].text == "var") {
		return false
	}
	assign := k+1 < len(toks) && toks[k+1].kind == 'p' && toks[k+1].text == "=" && !(k+2 < len(toks) && toks[k+2].kind == 'p' && toks[k+2].text == "=")
	compound := k+2 < len(toks) && toks[k+1].kind == 'p' && toks[k+1].text == "+" && toks[k+2].kind == 'p' && toks[k+2].text == "="
	switch {
	case field == "name" && (assign || compound), field == "setName":
		return true
	case (field == "buildFileName" || field == "projectDir") && (assign || compound), field == "setBuildFileName", field == "setProjectDir":
		return true
	}
	return false
}

// assignsProjectNames: the block assigns a project's name, build-file name
// or directory (x.name = .., x.setName(..), x.buildFileName = ..,
// x.projectDir = ..): a loop over the children doing so leaves their build
// files not known (review of 0.29.317, round 3, R3-1: a rename loop was
// not seen). One pass over the block, charged.
func (s *gSettingsEval) assignsProjectNames(lo, hi int) bool {
	toks := s.x.toks
	if !s.e.charge(hi - lo) {
		return true
	}
	for k := lo; k < hi && k < len(toks); k++ {
		if toks[k].kind == 'i' && gradleRenameAt(toks, k, lo) {
			return true
		}
	}
	return false
}

// kotlinLoop: listOf("a", "b").forEach { include(it) } (Kotlin settings).
func (s *gSettingsEval) kotlinLoop(stmt []gradleTok, end, next int, bind map[string]gVal, poison bool) {
	// listOf ( items ) . forEach
	if len(stmt) < 5 || stmt[1].text != "(" {
		if s.mentionsProjects(end, next) {
			s.e.unknownAll = true
		}
		return
	}
	depth, close := 0, -1
	for k := 1; k < len(stmt); k++ {
		if stmt[k].kind == 'p' && stmt[k].text == "(" {
			depth++
		} else if stmt[k].kind == 'p' && stmt[k].text == ")" {
			depth--
			if depth == 0 {
				close = k
				break
			}
		}
	}
	if close < 0 || close+2 != len(stmt)-1 || stmt[close+1].text != "." || stmt[close+2].text != "forEach" {
		if s.mentionsProjects(end, next) {
			s.e.unknownAll = true
		}
		return
	}
	var list []gVal
	for _, part := range gradleSplit(stmt[2:close]) {
		if len(part) > 0 {
			list = append(list, s.value(part, bind)...)
		}
	}
	s.loop(list, end, next, bind, poison)
}

// loop runs a closure body once per element, the element bound to `it` or
// to the closure's one parameter (`{ m -> ... }`).
func (s *gSettingsEval) loop(list []gVal, end, next int, bind map[string]gVal, poison bool) {
	toks := s.x.toks
	lo, hi := end+1, next-1
	param := "it"
	for k := lo; k < hi; k++ {
		// Charged (item 6 of round 8: an empty list's body's leading line
		// ends read on every run of a loop around it).
		if !s.e.charge(1) {
			return
		}
		if toks[k].kind == 'n' {
			continue
		}
		if toks[k].kind == 'i' && k+2 < hi && toks[k+1].text == "-" && toks[k+2].text == ">" {
			param, lo = toks[k].text, k+3
		}
		break
	}
	// The element's name is held too: a plain write of it in the body
	// (n = .., it = ..) is not followed (valuesMayChange; round 2, H-1).
	if s.held == nil {
		s.held = map[string]bool{}
	}
	s.held[param] = true
	if s.notScalar == nil {
		s.containers, s.scalars, s.notScalar = map[string]bool{}, map[string]bool{}, map[string]bool{}
	}
	s.notScalar[param] = true // an element may be a list (round 4, N-1: [mods].each { it.remove('c') })
	for _, v := range list {
		// An element costs its names' copy even when the body is empty
		// (item 6 of round 8; 0.29.316's too).
		if !s.e.charge(1 + len(bind)) {
			return
		}
		inner := map[string]gVal{}
		for k, x := range bind {
			inner[k] = x
		}
		inner[param] = v
		s.inLoop++
		s.walk(lo, hi, inner, poison || !v.known)
		s.inLoop--
	}
}

// cond decides a settings condition: 1 true, -1 false, 2 unknown.
func (s *gSettingsEval) cond(toks []gradleTok, bind map[string]gVal) int {
	toks = gradleUnparen(toks)
	// hasProperty('x') of the settings (review 46, M2): a name the build's
	// gradle.properties gives is there; any other may be a property of a
	// settings plugin or extension: not known. A name the settings hold
	// (s.vars) is not known either: a def local is no property, and an ext
	// written under a condition the reader does not decide may never be
	// set (round 3, M-1: Gradle 9.9.3 takes the else branch for
	// def p = 'x'; if (hasProperty('p')), WB/r3-M/oracle-m4.txt v04,
	// oracle-m2b.txt c01d, c12b).
	if len(toks) == 4 && toks[0].kind == 'i' && (toks[0].text == "hasProperty" || toks[0].text == "settings.hasProperty") &&
		toks[1].text == "(" && toks[2].kind == 's' && toks[3].text == ")" {
		if _, ok := s.e.rootProps[toks[2].text]; ok {
			return 1
		}
		return 2
	}
	if len(toks) == 1 && toks[0].kind == 'i' {
		switch toks[0].text {
		case "true":
			return 1
		case "false":
			return -1
		}
	}
	return 2
}

// ---- stage E: one pass over a script.

// evWalk reads lo..hi of a file's tokens in one pass: an assignment takes
// effect where it stands and a declaration reads the values as they are
// there. phase2: the top-level buildscript {} and plugins {} blocks were
// run first (runScript) and are skipped.
func (b *gradleBuild) evWalk(toks []gradleTok, lo, hi int, phase2 bool) {
	ev := b.ev
	e := ev.e
	var stack []string
	var quals []string
	var levels []gradleLevel
	var marks []byte // per level: 'n' as above, 'p' poison, 'o' another object, 't' a task
	level := func() gradleLevel {
		if len(levels) == 0 {
			return gradleLevel{}
		}
		return levels[len(levels)-1]
	}
	top := func() string {
		if len(stack) == 0 {
			return ""
		}
		return stack[len(stack)-1]
	}
	lastIf := map[int]int{}
	second, head := "", ""
	atStart := true
	stmtStart := lo
	parens := 0
	pop := func() {
		if len(stack) == 0 {
			return
		}
		switch marks[len(marks)-1] {
		case 'p':
			ev.poison--
		case 'o':
			ev.object--
		case 't':
			ev.task--
		case 'T':
			ev.task--
			ev.eager--
		case 'd':
			ev.object--
			ev.deferred--
		case 'A':
			ev.object--
			ev.deferred--
			ev.afterConf--
		case 'D':
			ev.task--
			ev.deferred--
		case 'R':
			ev.rootExt--
		case 'X':
			ev.inExt--
		}
		stack, quals, levels, marks = stack[:len(stack)-1], quals[:len(quals)-1], levels[:len(levels)-1], marks[:len(marks)-1]
		ev.leaveBlocks(len(stack))
	}
	push := func(name string, mark byte) {
		levels = append(levels, level().enter(name))
		stack = append(stack, name)
		outer := ""
		if len(quals) > 0 {
			outer = quals[len(quals)-1]
		}
		switch {
		case outer == gradleNoQualifier, gradleTypeWords[name] && len(outer)+len(second)+1 > gradleInterpolatedLimit:
			quals = append(quals, gradleNoQualifier)
		case gradleTypeWords[name] && second != "":
			quals = append(quals, outer+second+".")
		default:
			quals = append(quals, outer)
		}
		marks = append(marks, mark)
		ev.level = len(stack)
		switch mark {
		case 'p':
			ev.poison++
		case 'o':
			ev.object++
		case 't':
			ev.task++
		case 'T':
			ev.task++
			ev.eager++
		case 'd':
			ev.object++
			ev.deferred++
		case 'A':
			ev.object++
			ev.deferred++
			ev.afterConf++
		case 'D':
			ev.task++
			ev.deferred++
		case 'R':
			ev.rootExt++
		case 'X':
			ev.inExt++
		}
	}
	defer func() {
		for len(stack) > 0 {
			pop()
		}
	}()
	for i := lo; i < hi; i++ {
		if !e.charge(1) {
			return
		}
		t := toks[i]
		switch {
		case t.kind == 'p' && (t.text == "(" || t.text == "["):
			parens++
		case t.kind == 'p' && (t.text == ")" || t.text == "]"):
			if parens > 0 {
				parens--
			}
		case t.kind == 'n' && parens > 0:
			continue
		case t.kind == 'n':
			atStart, head = true, ""
			continue
		case t.kind == 'p' && t.text == "{":
			if parens > 0 {
				// A closure passed as an argument (findAll { }, a filter):
				// code the reader does not run.
				push(head, 'o')
				i = b.evParams(toks, i, hi)
				atStart, head = true, ""
				continue
			}
			if i > lo && toks[i-1].kind == 'p' && toks[i-1].text == "=" {
				// A closure as a value (def c = { .. }): it runs when it
				// is called, which the reader does not follow; what it does
				// is deferred (review 47, O5).
				push(head, 'd')
				i = b.evParams(toks, i, hi)
				atStart, head = true, ""
				continue
			}
			if c, ok := gradleNamedConfiguration(toks[stmtStart:i]); ok {
				// configurations.named('x') { .. }: the configuration x's
				// block.
				head = "configurations." + c
			}
			if e.lockRefAt(ev.file, stmtStart, i) && gradleLockBlock(head) {
				e.lockRead(ev.file, stmtStart, i)
			}
			depth := len(stack)
			end := e.blockEnd(ev.file, i)
			if skip := b.evBlock(toks, i, end, stmtStart, head, depth, phase2, lastIf, push); skip {
				i = end - 1
				atStart, head = true, ""
				continue
			}
			// The block was entered (evBlock pushed it): a loop's variable
			// and a closure's parameters are its locals (round 3, G3-F6).
			if head == "for" {
				b.evLoopVariable(toks[stmtStart+1 : i])
			}
			i = b.evParams(toks, i, end)
			atStart, head = true, ""
			continue
		case t.kind == 'p' && t.text == "}":
			pop()
			atStart, head = true, ""
			continue
		}
		if !atStart {
			continue
		}
		atStart = false
		stmtStart = i
		if t.kind == 'i' {
			head, second = t.text, ""
			for j := i; j < len(toks) && toks[j].kind == 'i'; j++ {
				if gradleTypeWords[toks[j].text] && j+1 < len(toks) && toks[j+1].kind == 'i' {
					head, second = toks[j].text, toks[j+1].text
					break
				}
			}
		}
		if head != "else" {
			delete(lastIf, len(stack))
		}
		at := level()
		inDeps := at.inDeps
		b.inShared, b.inSubOnly, b.forConfig = false, false, at.forConfig
		ev.site = i
		if top() == "plugins" && len(stack) == 1 && gradleWalkAtTop(toks, lo) && !gradlePluginEntryHead(head, t) {
			// A statement of the script's own plugins {} block (its top
			// level) that is no entry (pluginOther); what else it is, the
			// cases below read as before. A block of that name in another
			// (gradlePlugin { plugins { create("p") { } } }, or a body run
			// on the project: configure<..> { plugins { } }) is no plugin
			// requests (round 6, W-2).
			b.pluginOther(toks, i)
		}
		switch {
		case (inDeps || at.inRepos || at.inManagement) && b.evIsDeclaration(toks, i):
			// def v = .. (val, var, a type) inside dependencies { },
			// repositories { } or a management block: a local of that
			// block, as it is anywhere else (whole-chunk review round 3,
			// G3-F4: it was read as a declaration of the block, never
			// declared, and the name read after it was another's).
			b.assignment(toks, i, top(), "")
		case at.inManagement && (inDeps || top() == "dependencySet"):
			b.managedEntry(toks, i, head, top())
		case (inDeps || at.inRepos) && t.kind == 'i' && b.evIsAssignment(toks, i):
			// v = .. inside dependencies { } or repositories { }: the
			// closure's delegate, then the project (evSet decides).
			b.assignment(toks, i, top(), "")
		case inDeps:
			if next, ok := b.declaration(toks, i); ok {
				i = next - 1
				atStart, head = true, ""
			}
		case at.inRepos:
			if next, ok := b.repository(toks, i, at); ok {
				i = next - 1
				atStart, head = true, ""
			}
		case head == "mavenBom" && top() == "imports":
			b.mavenBom(toks, i)
		case (head == "bomProperty" || head == "bomProperties") && top() == "mavenBom":
			b.bomProperty(toks, i)
		case top() == "plugins" && len(stack) == 1 && gradleWalkAtTop(toks, lo) && gradlePluginEntryHead(head, t):
			// The script's own plugins {} block only, as pluginOther (round
			// 7, Z-5: protobuf { plugins { id("grpc") { } } } is another
			// object's, and marked the project where Gradle 9.9.3 declares
			// the child's pluginManagement 2.0, WB/fix16/fx/oracle-f16.txt
			// z5_nested_plugins_kts).
			b.pluginEntry(toks, i, head)
		case top() == "dependencyLocking" || b.lockStatement(toks, i):
			b.evLocking(toks, i, stack)
		case head == "evaluationDependsOnChildren" || head == "project.evaluationDependsOnChildren":
			// Project.evaluationDependsOnChildren: each child evaluated now.
			for _, c := range ev.target.children {
				e.evaluate(c)
			}
		case head == "evaluationDependsOn" || head == "project.evaluationDependsOn":
			stmt, _ := b.statement(toks, i)
			args := gradleUnparen(stmt[1:])
			if len(args) == 1 && args[0].kind == 's' {
				if p := e.relativeProject(ev.target, args[0].text); p != nil {
					e.evaluate(p)
				}
			}
		case head == "apply" || head == "project.apply" || strings.HasSuffix(head, ".apply"):
			stmt, end := b.statement(toks, i)
			if r, onTarget := b.evReceiver(head); head == "apply" || onTarget || r == "project.apply" {
				b.evApply(stmt[1:])
			} else {
				// apply on an object the reader does not know (another
				// project, a loop's element): any name of any project.
				for _, p := range e.order {
					e.setWild(p)
				}
			}
			i = end - 1
			atStart, head = true, ""
		case t.kind == 'i' && b.evBeanCall(toks, i, top(), quals):
			// setVersion('2.0'), version '2.0': read as the assignment.
		case t.kind == 'i':
			qual := ""
			if len(quals) > 0 {
				qual = quals[len(quals)-1]
			}
			if qual != gradleNoQualifier {
				before := ev.sets
				b.assignment(toks, i, top(), qual)
				if ev.sets == before {
					b.evUnread(toks, i)
				}
			}
		}
	}
}

// evBeanCall reads the setter and command forms of the project's version
// and group (setVersion('2.0'), project.setGroup(..), version '2.0',
// version('2.0')) as the assignment they are (review 47, I4: Project's
// setVersion; a property named as a method with one argument sets it).
func (b *gradleBuild) evBeanCall(toks []gradleTok, i int, block string, quals []string) bool {
	stmt, _ := b.statement(toks, i)
	if len(stmt) < 2 || stmt[0].kind != 'i' {
		return false
	}
	prefix, name := "", stmt[0].text
	if n, ok := strings.CutPrefix(name, "project."); ok {
		prefix, name = "project.", n
	}
	prop := ""
	switch name {
	case "setVersion", "setGroup":
		if stmt[1].kind == 'p' && stmt[1].text == "(" {
			prop = strings.ToLower(name[3:4]) + name[4:]
		}
	case "version", "group":
		// The command form's argument is an expression: a string, a name,
		// or a parenthesised call (version('2.0')); anything else (a
		// label, "group:", a map key) is no setter.
		if stmt[1].kind == 's' || stmt[1].kind == 'i' || (stmt[1].kind == 'p' && stmt[1].text == "(") {
			prop = name
		} else if !(stmt[1].kind == 'p' && (stmt[1].text == "=" || stmt[1].text == "." || stmt[1].text == "{" || stmt[1].text == "[")) &&
			b.ev.object == 0 && b.ev.task == 0 {
			// version /2.0/, group: ..: a form the reader does not read
			// (a slashy string, a label): what it does to the project's
			// version or group is not known (review 51, F03).
			b.ev.target.beanOpen = true
		}
	}
	if prop == "" {
		return false
	}
	// The argument ends with its line (a statement that does not end runs
	// on to the end of the file, and the walk begins one at every line of
	// it: copying it whole at each was the square of the file, review 50
	// F7). Charged to the work bound.
	for k, tk := range stmt {
		if k > 0 && tk.kind == 'n' {
			stmt = stmt[:k]
			break
		}
	}
	b.ev.e.charge(len(stmt))
	qual := ""
	if len(quals) > 0 {
		qual = quals[len(quals)-1]
	}
	if qual == gradleNoQualifier {
		return false
	}
	args := b.unparen(stmt[1:])
	synth := make([]gradleTok, 0, len(args)+3)
	synth = append(synth, gradleTok{kind: 'i', text: prefix + prop}, gradleTok{kind: 'p', text: "="})
	synth = append(synth, args...)
	synth = append(synth, gradleTok{kind: 'n'})
	b.assignment(synth, 0, block, qual)
	return true
}

// lockStatement: the statement at i names the lock state's DSL.
func (b *gradleBuild) lockStatement(toks []gradleTok, i int) bool {
	e := b.ev.e
	if len(e.lockRefs[b.ev.file]) == 0 {
		return false
	}
	_, end := b.statement(toks, i)
	return e.lockRefAt(b.ev.file, i, end)
}

// gradleNamedConfiguration: toks are configurations.named('x') or
// configurations.getByName('x') (Groovy or Kotlin): x.
func gradleNamedConfiguration(toks []gradleTok) (string, bool) {
	if len(toks) == 4 && toks[0].kind == 'i' && toks[1].text == "(" && toks[2].kind == 's' && toks[3].text == ")" {
		switch strings.TrimPrefix(toks[0].text, "project.") {
		case "configurations.named", "configurations.getByName":
			return toks[2].text, true
		}
	}
	return "", false
}

// gradleLockBlock: a block whose head names the lock state's DSL and that
// the lock reader reads (gradleLockContext).
func gradleLockBlock(head string) bool {
	h := strings.TrimPrefix(head, "project.")
	return h == "dependencyLocking" || h == "rootProject.dependencyLocking"
}

// evUnread: a statement the assignment reader read as setting nothing that
// reaches the extra properties by a way the reader does not model
// (extensions.getByName('ext').set(..), getExtensions().getExtraProperties(),
// the<ExtraPropertiesExtension>(), a project's properties or metaClass)
// could set any name of the project: every name of it is unknown from here
// (review 46, the design rule: never silent). A rootProject. receiver is the
// root's; any other receiver the reader does not know, every project's.
func (b *gradleBuild) evUnread(toks []gradleTok, i int) {
	stmt, end := b.statement(toks, i)
	if end < len(toks) && toks[end].kind == 'p' && toks[end].text == "{" {
		// The statement opens a block: evBlock decides what its body is
		// (ext { }, rootProject.ext { }, a closure of another object).
		return
	}
	// The receiver chain is at the statement's start: no further than
	// gradleUnreadLHS tokens are looked at (a statement that does not end
	// runs to the end of the file, and is begun again at every brace).
	if len(stmt) > gradleUnreadLHS {
		stmt = stmt[:gradleUnreadLHS]
	}
	// A write into the map properties / getProperties() returns sets
	// nothing: it is a copy (DefaultExtraPropertiesExtension.getProperties
	// returns a new HashMap of the storage; Gradle 9.9.1 answered the value
	// before the put, review 46 L47). Only the spelling where the map
	// method follows the accessor directly is taken; any other stays unknown.
	if stmt[0].kind == 'i' {
		parts := strings.Split(stmt[0].text, ".")
		if n := len(parts); n >= 2 && (parts[n-2] == "properties" || parts[n-2] == "getProperties") {
			switch parts[n-1] {
			case "put", "putAll", "remove", "clear", "putIfAbsent":
				ok := true
				for _, q := range parts[:n-2] {
					if q != "project" && q != "ext" && q != "extra" && q != "rootProject" {
						ok = false
					}
				}
				if ok {
					return
				}
			}
		}
	}
	reaches := false
	for _, t := range stmt {
		if t.kind != 'i' {
			continue
		}
		for _, part := range strings.Split(t.text, ".") {
			switch part {
			// (properties / getProperties is a copy: DefaultExtraPropertiesExtension
			// .getProperties "must return a mutable map", a new HashMap; a
			// put into it sets nothing. Review 46, L47.)
			case "ext", "extra", "extensions", "getExtensions", "extraProperties", "getExtraProperties", "ExtraPropertiesExtension",
				"setProperty", "metaClass", "setMetaClass":
				reaches = true
			}
		}
	}
	if !reaches || len(stmt) == 0 {
		return
	}
	e := b.ev.e
	switch head := stmt[0].text; {
	case stmt[0].kind == 'i' && strings.HasPrefix(head, "rootProject."):
		e.setWild(e.projects[":"])
	case stmt[0].kind == 'i' && (strings.HasPrefix(head, "project.") || !strings.Contains(head, ".") || strings.HasPrefix(head, "ext") ||
		strings.HasPrefix(head, "extensions") || strings.HasPrefix(head, "getExtensions") || strings.HasPrefix(head, "extra")):
		e.setWild(b.ev.target)
	default:
		for _, p := range e.order {
			e.setWild(p)
		}
	}
}

// gradleUnreadLHS is how far evUnread looks for a write: the longest
// left-hand side of an assignment the reader can meet in a real build
// (rootProject.childProjects.app.extensions.extraProperties.set(...) is a
// few tokens) many times over.
const gradleUnreadLHS = 64

// evBlock decides what a block that opens at toks[open] is, at the point
// the walk is. It returns true when the block was dealt with whole (run on
// other projects, deferred, or skipped); otherwise push was called for it.
func (b *gradleBuild) evBlock(toks []gradleTok, open, end, stmtStart int, head string, depth int, phase2 bool, lastIf map[int]int, push func(string, byte)) bool {
	ev := b.ev
	e := ev.e
	body := func() (int, int) { return open + 1, end - 1 }
	inert := ev.object > 0 || ev.task > 0
	switch {
	case phase2 && depth == 0 && (head == "buildscript" || head == "plugins"):
		return true
	case head == "if":
		c := 2
		if !inert {
			c = b.evCond(toks[stmtStart+1 : open])
		}
		lastIf[depth] = c
		switch c {
		case 1:
			push(head, 'n')
		case -1:
			return true
		default:
			push(head, 'p')
		}
		return false
	case head == "else":
		prev, had := lastIf[depth]
		c := 1
		if stmtStart+1 < open && toks[stmtStart+1].kind == 'i' && toks[stmtStart+1].text == "if" {
			c = b.evCond(toks[stmtStart+2 : open])
		}
		switch {
		case !had || prev == 2 || c == 2:
			lastIf[depth] = 2
			push(head, 'p')
		case prev == 1:
			return true
		case c == 1:
			lastIf[depth] = 1
			push(head, 'n')
		default:
			lastIf[depth] = -1
			return true
		}
		return false
	case head == "try" || head == "finally":
		push(head, 'n')
		return false
	case gradleControlFlow[head]:
		// catch (runs on an exception), loops, when: may run any number of
		// times.
		push(head, 'p')
		return false
	case head == "ext" || head == "extra" || head == "project.ext" || head == "project.extra" || head == "ext.with" || head == "project.ext.with":
		push(head, 'X')
		return false
	case head == "rootProject.ext" || head == "rootProject.extra" || head == "rootProject.ext.with":
		push(head, 'R')
		return false
	case gradleDeferredBlock(head):
		// Runs later or never (review 46): what it sets is not known from
		// here, and what it declares is not read at its definition.
		switch {
		case strings.HasPrefix(head, "tasks."):
			push(head, 'D')
		case gradleConfiguredBlock(head):
			push(head, 'A')
		default:
			push(head, 'd')
		}
		return false
	case head == "task" || head == "tasks.create" || head == "project.task":
		push(head, 'T')
		return false
	case ev.param != "" && ev.param != "it" && !inert && strings.HasPrefix(head, "it."):
		// { p -> it.x { .. } }: a closure that names its parameter has no
		// it of its own, and Gradle 9.9.1 fails where no enclosing closure
		// gives one ("Could not get unknown property 'it' for project";
		// whole-chunk review round 6, R6-I1: C8 gave the block's rows). The
		// reader does not know whether one does: the file is not read.
		b.evHold(errGradleDependencyUnread, head)
		return true
	case b.evProjectDependencies(head):
		// project.dependencies { }, and the same through the closure's
		// parameter (a block's or afterEvaluate's): the project's own
		// dependencies block (whole-chunk review round 5,
		// G5-6: afterEvaluate { p -> p.dependencies { .. p.libs.kx } } was
		// another object's closure, where p.libs.kx was not known).
		push(head, 'n')
		return false
	case head == "buildscript" || head == "dependencies" ||
		head == "repositories" || head == "plugins" || head == "dependencyLocking" || head == "constraints" ||
		head == "dependencyManagement" || head == "imports" || head == "dependencySet" || head == "mavenBom" ||
		head == "pluginManagement" || head == "dependencyResolutionManagement":
		push(head, 'n')
		return false
	case head == "allprojects" || head == "subprojects" || head == "project" || head == "configure" || head == "rootProject" ||
		head == "project.allprojects" || head == "project.subprojects" || head == "rootProject.allprojects" || head == "rootProject.subprojects":
		targets, known := b.evTargets(toks[stmtStart:open], head)
		lo, hi := body()
		poison := !known || inert || ev.poison > 0
		if !known {
			targets = append([]*gProject{ev.target}, e.descendants(ev.target)...)
		}
		for _, p := range targets {
			b.evRunBody(lo, hi, p, poison)
		}
		return true
	case head == "afterEvaluate" || head == "project.afterEvaluate":
		lo, hi := body()
		if ev.target.evaluated {
			b.evRunBody(lo, hi, ev.target, true)
			return true
		}
		// It runs after the script: it sees the locals declared before
		// it, not the ones declared after it (G3-F6; gLocals: the scopes
		// and the number reached, never a copy of them, G4-2).
		d := gDeferred{file: ev.file, lo: lo, hi: hi, locals: ev.locals, cut: e.declSeq + 1, manifest: ev.manifest, poison: inert || ev.poison > 0,
			later: ev.inLater(), configured: ev.inConfigured()}
		ev.target.after = append(ev.target.after, d)
		return true
	case strings.HasPrefix(head, "tasks.") || head == "tasks":
		push(head, 't')
		return false
	default:
		push(head, 'o')
		return false
	}
}

// gradleParamTokens bounds how far a block's start is read for its
// parameters (evParams): a list of a few names and types.
const gradleParamTokens = 64

// evLoopVariable declares the variable of a for loop whose head (the
// tokens between for and the block) is head: for (x in ..), for (def x
// in ..), for (String x : ..), for (int i = 0; ..), Kotlin's for (x: T in
// ..) and for ((a, b) in ..). Its value is not known (the element is not
// read): what names it is not known either, and it hides the project's
// names and a catalogue of its name (Groovy and Kotlin both scope it to
// the loop).
func (b *gradleBuild) evLoopVariable(head []gradleTok) {
	if len(head) > gradleParamTokens {
		head = head[:gradleParamTokens]
	}
	if len(head) < 2 || head[0].kind != 'p' || head[0].text != "(" {
		return
	}
	if head[1].kind == 'p' && head[1].text == "(" {
		// Kotlin's destructuring: every name up to the closing paren.
		for _, t := range head[2:] {
			if t.kind == 'p' && t.text == ")" {
				return
			}
			if t.kind == 'i' {
				b.ev.declare(t.text, gVal{})
			}
		}
		return
	}
	name := ""
	for _, t := range head[1:] {
		switch {
		case t.kind == 'i' && t.text != "in":
			name = t.text
			continue
		case t.kind == 'i' || (t.kind == 'p' && (t.text == ":" || t.text == "=" || t.text == ";")):
			if name != "" && !strings.Contains(name, ".") {
				b.ev.declare(name, gVal{})
			}
		}
		return
	}
}

// evParams declares the parameters of the closure whose brace is at open
// ({ a, b -> }, { String a -> }, Kotlin's { a: T -> } and { (k, v) -> })
// as locals of its block, their values not known. It answers the index
// of the arrow's last token, or open when the block has no parameter list
// the reader reads (it is then read as before, statement by statement).
func (b *gradleBuild) evParams(toks []gradleTok, open, hi int) int {
	k := open + 1
	for k < hi && toks[k].kind == 'n' {
		k++
	}
	var names []string
	last, typed, inParen := "", false, false
	for n := 0; k+1 < hi && n < gradleParamTokens; k, n = k+1, n+1 {
		t := toks[k]
		switch {
		case t.kind == 'p' && t.text == "-" && toks[k+1].kind == 'p' && toks[k+1].text == ">":
			if inParen {
				return open
			}
			if last != "" {
				names = append(names, last)
			}
			for _, name := range names {
				if !strings.Contains(name, ".") {
					b.ev.declare(name, gVal{})
				}
			}
			return k + 1
		case t.kind == 'i':
			if !typed {
				last = t.text
			}
		case t.kind == 'p' && t.text == ",":
			if last == "" {
				return open
			}
			names, last, typed = append(names, last), "", false
		case t.kind == 'p' && t.text == ":" && last != "":
			typed = true // a Kotlin type follows the name
		case t.kind == 'p' && t.text == "(" && !inParen && last == "" && len(names) == 0:
			inParen = true
		case t.kind == 'p' && t.text == ")" && inParen:
			inParen = false
		default:
			return open
		}
	}
	return open
}

// evIsAssignment: the statement at i is name = value.
func (b *gradleBuild) evIsAssignment(toks []gradleTok, i int) bool {
	stmt, _ := b.statement(toks, i)
	return len(stmt) >= 3 && stmt[0].kind == 'i' && stmt[1].kind == 'p' && stmt[1].text == "=" && !(stmt[2].kind == 'p' && stmt[2].text == "=")
}

// evIsDeclaration: the statement at i declares a local: modifiers (def,
// val, var, a type word), a name, then = or by (assignment's form).
func (b *gradleBuild) evIsDeclaration(toks []gradleTok, i int) bool {
	if toks[i].kind != 'i' || !(gradleModifiers[toks[i].text] || gradleTypeWord(toks[i].text)) {
		return false
	}
	stmt, _ := b.statement(toks, i)
	j := 0
	for j < len(stmt) && stmt[j].kind == 'i' && gradleModifiers[stmt[j].text] {
		j++
	}
	if gradleTypedName(stmt, j) >= 0 {
		return true // Map libs = .. (G4-6)
	}
	if j == 0 || j >= len(stmt) || stmt[j].kind != 'i' {
		return false
	}
	j++
	if j+1 < len(stmt) && stmt[j].kind == 'p' && stmt[j].text == ":" && stmt[j+1].kind == 'i' {
		j += 2 // a Kotlin type
	}
	return j < len(stmt) && ((stmt[j].kind == 'p' && stmt[j].text == "=") || (stmt[j].kind == 'i' && stmt[j].text == "by"))
}

// gradleDeferredBlock: a closure Gradle keeps and runs later, or when
// something happens, or never: plugins.withId / pluginManager.withPlugin
// (when the plugin is applied), lazy task configuration (tasks.register,
// named, withType, configureEach, matching), task actions (doFirst,
// doLast), the build's listeners, and a closure assigned to a name (def c =
// { .. }; run when called).
func gradleDeferredBlock(head string) bool {
	h := strings.TrimPrefix(head, "project.")
	switch h {
	case "plugins.withId", "pluginManager.withPlugin", "plugins.withType", "plugins.whenPluginAdded", "plugins.all",
		"tasks.register", "tasks.named", "tasks.withType", "tasks.configureEach", "tasks.matching", "tasks.all", "tasks.whenTaskAdded",
		"doFirst", "doLast", "gradle.projectsEvaluated", "gradle.taskGraph.whenReady", "gradle.buildFinished", "gradle.afterProject",
		"gradle.beforeProject", "def", "val", "var":
		return true
	}
	return false
}

// gradleConfiguredBlock: a deferred block (gradleDeferredBlock) Gradle runs
// once every project is configured: the build's listeners of the end of
// configuration and of the build, and a task's actions (run when the task
// is). What a block run from it reads on a project is what that project
// holds once evaluated (catalogueScope).
func gradleConfiguredBlock(head string) bool {
	switch strings.TrimPrefix(head, "project.") {
	case "gradle.projectsEvaluated", "gradle.taskGraph.whenReady", "gradle.buildFinished", "doFirst", "doLast":
		return true
	}
	return false
}

// evRunBody runs a block's body on one project (a closure with the project
// as its delegate, ConfigureUtil DELEGATE_FIRST): the same file, the same
// manifest, the script's locals in reach.
func (b *gradleBuild) evRunBody(lo, hi int, p *gProject, poison bool) {
	ev := b.ev
	nb := ev.e.builder(ev.file, b.idx, p, ev.manifest, &gLocals{m: map[string]gVal{}, parent: ev.locals})
	nb.ev.poison = ev.poison
	if poison && nb.ev.poison == 0 {
		nb.ev.poison = 1
	}
	nb.ev.depth = ev.depth
	// A block run from a closure Gradle runs later runs then too.
	nb.ev.later, nb.ev.configured = ev.inLater(), ev.inConfigured()
	// { p -> ... }: p is the project the block runs on.
	nb.ev.param, lo = gradleClosureParam(b.idx.toks, lo, hi)
	nb.evWalk(b.idx.toks, lo, hi, false)
	ev.e.collect(nb)
}

// evProjectDependencies: head names the target project's dependencies
// block through a receiver: project., or the parameter the closure names
// the project by ({ p -> p.dependencies { } }). Not it.dependencies: in
// the closure that block runs, it is that closure's own parameter (the
// DependencyHandler; Gradle 9.9.1 fails on it.libs.kx there, V13 of round
// 5), which the walk reads as an object's closure, as before.
func (b *gradleBuild) evProjectDependencies(head string) bool {
	if head == "project.dependencies" {
		return true
	}
	ev := b.ev
	return ev.param != "" && ev.object == 0 && ev.task == 0 && head == ev.param+".dependencies"
}

// evReceiver is a written name with the closure's own project receiver
// (it., the parameter.) taken off: what it names on the target.
func (b *gradleBuild) evReceiver(written string) (rest string, target bool) {
	if b.ev.object > 0 || b.ev.task > 0 {
		// it is a loop's element or the object's own: not the project.
		return written, false
	}
	for _, r := range []string{"it.", b.ev.param + "."} {
		if r != "." && strings.HasPrefix(written, r) {
			return "project." + strings.TrimPrefix(written, r), true
		}
	}
	return written, false
}

// evTargets are the projects a cross-project block runs on, in Gradle's
// order; known false when they cannot be worked out.
func (b *gradleBuild) evTargets(stmt []gradleTok, head string) ([]*gProject, bool) {
	ev := b.ev
	e := ev.e
	self := ev.target
	if strings.HasPrefix(head, "rootProject.") {
		self = e.projects[":"]
		head = strings.TrimPrefix(head, "rootProject.")
	}
	head = strings.TrimPrefix(head, "project.")
	var flat []gradleTok
	for _, t := range stmt {
		if t.kind != 'n' {
			flat = append(flat, t)
		}
	}
	switch head {
	case "allprojects":
		if len(flat) != 1 {
			return nil, false
		}
		return append([]*gProject{self}, e.descendants(self)...), true
	case "subprojects":
		if len(flat) != 1 {
			return nil, false
		}
		return e.descendants(self), true
	case "rootProject":
		if len(flat) != 1 {
			return nil, false
		}
		return []*gProject{e.projects[":"]}, true
	case "project":
		args := gradleUnparen(flat[1:])
		if len(args) != 1 || args[0].kind != 's' || strings.Contains(args[0].text, "$") {
			return nil, false
		}
		p := e.relativeProject(self, args[0].text)
		if p == nil {
			return nil, false
		}
		return []*gProject{p}, true
	case "configure":
		args := gradleUnparen(flat[1:])
		var items [][]gradleTok
		if len(args) >= 2 && args[0].text == "[" && args[len(args)-1].text == "]" {
			items = gradleSplit(args[1 : len(args)-1])
		} else {
			items = [][]gradleTok{args}
		}
		var out []*gProject
		for _, it := range items {
			switch {
			case len(it) == 1 && it[0].kind == 'i' && (it[0].text == "subprojects" || it[0].text == "project.subprojects"):
				out = append(out, e.descendants(self)...)
			case len(it) == 1 && it[0].kind == 'i' && (it[0].text == "allprojects" || it[0].text == "project.allprojects"):
				out = append(append(out, self), e.descendants(self)...)
			case len(it) == 1 && it[0].kind == 'i' && (it[0].text == "rootProject"):
				out = append(out, e.projects[":"])
			case len(it) == 1 && it[0].kind == 'i' && (it[0].text == "project"):
				out = append(out, self)
			case len(it) == 4 && it[0].kind == 'i' && it[0].text == "project" && it[1].text == "(" && it[2].kind == 's' && it[3].text == ")" && !strings.Contains(it[2].text, "$"):
				p := e.relativeProject(self, it[2].text)
				if p == nil {
					return nil, false
				}
				out = append(out, p)
			default:
				return nil, false
			}
		}
		return out, true
	}
	return nil, false
}

// relativeProject is Project.project(path): absolute from the root, or
// relative to p.
func (e *gEval) relativeProject(p *gProject, path string) *gProject {
	if path == ":" {
		return e.projects[":"]
	}
	if strings.HasPrefix(path, ":") {
		return e.projects[path]
	}
	if p.path == ":" {
		return e.projects[":"+path]
	}
	return e.projects[p.path+":"+path]
}

// evApply runs apply from: / apply plugin: where it is written.
func (b *gradleBuild) evApply(args []gradleTok) {
	ev := b.ev
	e := ev.e
	args = b.unparen(args)
	for _, part := range gradleSplit(args) {
		if len(part) < 3 || part[0].kind != 'i' || part[1].kind != 'p' || (part[1].text != ":" && part[1].text != "=") {
			continue
		}
		v := part[2:]
		switch part[0].text {
		case "from":
			path, ok := b.evFile(v)
			if !ok || ev.object > 0 || ev.task > 0 || ev.poison > 0 {
				e.setWild(ev.target)
				continue
			}
			if ev.depth >= gradleApplyDepth {
				e.setWild(ev.target)
				continue
			}
			content, read := e.read(path)
			if !read {
				e.setWild(ev.target)
				continue
			}
			nb := e.builder(path, e.index(path, content), ev.target, ev.manifest, &gLocals{m: map[string]gVal{}})
			nb.ev.depth = ev.depth + 1
			nb.evWalk(nb.idx.toks, 0, len(nb.idx.toks), false)
			e.collect(nb)
		case "plugin":
			if v[0].kind == 's' {
				b.evPlugin(v[0].text, "")
			} else {
				// A plugin class (apply plugin: SomeClass): code.
				ev.target.beanOpen = true
				if e.buildLogic {
					e.setWild(ev.target)
				}
			}
		}
	}
}

// evFile resolves the file an apply from: names: relative to the project
// directory, $rootDir, rootProject.file(..), file(..), project.file(..).
func (b *gradleBuild) evFile(v []gradleTok) (string, bool) {
	ev := b.ev
	base := ev.target.dir
	var raw string
	switch {
	case len(v) == 1 && v[0].kind == 's':
		s := v[0].text
		if v[0].interp {
			var ok bool
			s, ok = b.interpolate(s)
			if !ok {
				return "", false
			}
		}
		raw = s
	case len(v) == 4 && v[0].kind == 'i' && v[1].text == "(" && v[2].kind == 's' && v[3].text == ")":
		switch v[0].text {
		case "rootProject.file":
			base = ev.e.projects[":"].dir
		case "file", "project.file":
		default:
			return "", false
		}
		raw = v[2].text
		if v[2].interp {
			var ok bool
			if raw, ok = b.interpolate(raw); !ok {
				return "", false
			}
		}
	default:
		return "", false
	}
	if strings.Contains(raw, "://") {
		return "", false
	}
	p := raw
	if !filepath.IsAbs(p) {
		p = filepath.Join(base, filepath.FromSlash(raw))
	}
	p = filepath.Clean(p)
	if !ev.e.t.within(p) {
		return "", false
	}
	return p, true
}

// gradleCorePlugin: a plugin of Gradle's own distribution (no dot in its id,
// or org.gradle.*), which sets no project property a declaration reads.
func gradleCorePlugin(id string) bool {
	// DefaultPluginRegistry.lookup 175-181: an id with no namespace is
	// looked up first as org.gradle.<id>; anything else (a no-dot id the
	// build's own logic declares included) is not Gradle's (review 48, H-V).
	return gradleCorePlugins[strings.TrimPrefix(id, "org.gradle.")]
}

// gradleCorePlugins are Gradle 9.9.1's own plugin ids, without their
// org.gradle. namespace: the META-INF/gradle-plugins descriptors of the
// distribution's lib/ and lib/plugins/ jars (86 of them).
var gradleCorePlugins = map[string]bool{"antlr": true, "application": true, "assembler": true, "assembler-lang": true, "base": true, "binary-base": true, "build-dashboard": true, "build-init": true, "c": true, "c-lang": true, "checkstyle": true, "clang-compiler": true, "codenarc": true, "component-base": true, "component-model-base": true, "component-reporting-tasks": true, "cpp": true, "cpp-application": true, "cpp-lang": true, "cpp-library": true, "cpp-unit-test": true, "cunit": true, "cunit-test-suite": true, "distribution": true, "distribution-base": true, "ear": true, "eclipse": true, "eclipse-wtp": true, "gcc-compiler": true, "google-test": true, "google-test-test-suite": true, "groovy": true, "groovy-base": true, "groovy-gradle-plugin": true, "help-tasks": true, "idea": true, "ivy-publish": true, "jacoco": true, "jacoco-report-aggregation": true, "java": true, "java-base": true, "java-gradle-plugin": true, "java-library": true, "java-library-distribution": true, "java-platform": true, "java-test-fixtures": true, "jvm-ecosystem": true, "jvm-test-suite": true, "jvm-toolchain-management": true, "jvm-toolchains": true, "kotlin.kotlin-dsl-project": true, "kotlin.kotlin-dsl-root-project": true, "language-base": true, "lifecycle-base": true, "maven-publish": true, "microsoft-visual-cpp-compiler": true, "model-reporting-tasks": true, "native-component": true, "native-component-model": true, "objective-c": true, "objective-c-lang": true, "objective-cpp": true, "objective-cpp-lang": true, "pmd": true, "project-report": true, "project-reports": true, "publishing": true, "reporting-base": true, "scala": true, "scala-base": true, "signing": true, "software-reporting-tasks": true, "standard-tool-chains": true, "swift-application": true, "swift-library": true, "swiftpm-export": true, "test-report-aggregation": true, "test-suite-base": true, "version-catalog": true, "visual-studio": true, "war": true, "windows-resource-script": true, "windows-resources": true, "wrapper": true, "xcode": true, "xctest": true}

// applyPlugins applies what a plugins {} block of phase 1 named.
func (e *gEval) applyPlugins(b *gradleBuild, target *gProject, manifest string) {
	ids := make([]string, 0, len(b.plugins))
	for id := range b.plugins {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	for _, id := range ids {
		b.evPlugin(id, b.plugins[id])
	}
}

// evPlugin is one plugin applied to the target (plan decision D4): a
// precompiled script plugin of the build's buildSrc runs its script here; a
// core or published plugin sets nothing; any other plugin of the build's own
// logic may set anything.
func (b *gradleBuild) evPlugin(id, version string) {
	ev := b.ev
	e := ev.e
	if script, ok := e.scripts[id]; ok {
		if ev.depth >= gradleApplyDepth {
			e.setWild(ev.target)
			return
		}
		content, read := e.read(script)
		if !read {
			e.setWild(ev.target)
			return
		}
		// Its declarations are the plugin's: not rows of this file (plan:
		// the convention plugins' own rows are a later decision).
		nb := e.builder(script, e.index(script, content), ev.target, "", &gLocals{m: map[string]gVal{}})
		nb.ev.depth = ev.depth + 1
		nb.evWalk(nb.idx.toks, 0, len(nb.idx.toks), false)
		return
	}
	if !gradleCorePlugin(id) {
		// Not Gradle's own: whether it sets the project's version or
		// group is not known (review 47, I4).
		ev.target.beanOpen = true
	}
	if gradleCorePlugin(id) || version != "" || !e.buildLogic {
		return
	}
	e.setWild(ev.target)
}

// findScriptPlugins lists the precompiled script plugins of a buildSrc or
// an included build: src/main/groovy/**/<id>.gradle and
// src/main/kotlin/**/<id>.gradle.kts (with the file's package in front of a
// Kotlin one), at any depth (review 48, H-V: a plugin in a subdirectory was
// missed). Each directory is listed once (by its resolved path) and every
// entry is charged to the work bound (review 48, B3). fromBuildSrc: dir
// is the build's own buildSrc (scriptBuildSrc).
func (e *gEval) findScriptPlugins(dir string, fromBuildSrc bool) {
	if !e.t.gradleDirInClone(dir) {
		return
	}
	e.buildLogic = true
	for _, sub := range []string{"groovy", "kotlin"} {
		stack := []string{filepath.Join(dir, "src", "main", sub)}
		for len(stack) > 0 && !e.over {
			d := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			entries, key, ok := e.t.gradleList(d)
			if !ok || key == "" || e.listed[key] {
				continue
			}
			if e.listed == nil {
				e.listed = map[string]bool{}
			}
			e.listed[key] = true
			e.charge(1 + len(entries))
			for _, en := range entries {
				name := en.Name()
				switch {
				case en.IsDir():
					stack = append(stack, filepath.Join(d, name))
				case !en.Type().IsRegular():
				case sub == "groovy" && strings.HasSuffix(name, ".gradle"):
					e.addScript(strings.TrimSuffix(name, ".gradle"), filepath.Join(d, name), fromBuildSrc)
				case sub == "kotlin" && strings.HasSuffix(name, ".gradle.kts"):
					id := strings.TrimSuffix(name, ".gradle.kts")
					if content, ok := e.read(filepath.Join(d, name)); ok {
						for _, line := range strings.SplitN(content, "\n", 20) {
							if pkg, ok := strings.CutPrefix(strings.TrimSpace(line), "package "); ok {
								id = strings.TrimSpace(pkg) + "." + id
								break
							}
						}
					}
					e.addScript(id, filepath.Join(d, name), fromBuildSrc)
				}
			}
		}
	}
}

// addScript records a precompiled script plugin by its id. buildSrc's,
// listed first (run), is kept when an included build has one of the same
// id: Gradle 9.9.3 applies buildSrc's (round 3, K-5,
// WB/r3-K/out/oracle-k2.txt k09; manifest-readers.md: a name seen twice is
// never overwritten in silence). Two included builds with one id: the
// later one, as before (a script of each marks the project alike).
func (e *gEval) addScript(id, path string, fromBuildSrc bool) {
	if _, had := e.scripts[id]; had && e.scriptBuildSrc[id] && !fromBuildSrc {
		return
	}
	e.scripts[id] = path
	if !fromBuildSrc {
		delete(e.scriptBuildSrc, id)
		return
	}
	if e.scriptBuildSrc == nil {
		e.scriptBuildSrc = map[string]bool{}
	}
	e.scriptBuildSrc[id] = true
}

// scriptFromBuildSrc: the script plugin id is the build's own buildSrc's
// (scriptBuildSrc): pluginGivesRow does not mark the project for it.
func (e *gEval) scriptFromBuildSrc(id string) bool { return e.scriptBuildSrc[id] }

// ---- the lookup chain and the setter.

// evLookup is the value of an expression read at this point.
func (b *gradleBuild) evLookup(expr string) (string, bool) {
	expr = strings.TrimSpace(expr)
	if strings.HasPrefix(expr, "->") {
		// "${-> v}": a closure, called each time the string is turned into
		// text, with the values of then (review 47, I5): not known here.
		b.lost = true
		return "", false
	}
	if len(expr) > gradleInterpolatedLimit {
		// Longer than a value can be (an unclosed ${ runs to the next
		// brace): not read, and not tokenised again at every place.
		b.lost = true
		return "", false
	}
	if !gradlePlainName(expr) {
		v := b.evExpr(gradleTokens(expr, gradleLangOf(b.ev.file)))
		if !v.known {
			b.lost = true
		}
		return v.s, v.known
	}
	v, found := b.evName(expr)
	if found && (!v.known || v.isMap) {
		// A map turned into text (Groovy's [k:v], Kotlin's {k=v}) is not
		// rendered here.
		b.lost = true
		return "", false
	}
	return v.s, found && v.known
}

// gradlePlainName: a name, a dotted name, ext["x"] forms: what gradleVarName
// reduces.
func gradlePlainName(expr string) bool {
	for i := 0; i < len(expr); i++ {
		c := expr[i]
		if gradleIdentPart(c) || c == '.' || c == '[' || c == ']' || c == '"' || c == '\'' || c == '(' || c == ')' || c == '-' {
			continue
		}
		return false
	}
	return !strings.Contains(expr, "()") || strings.HasSuffix(expr, ".get()") || strings.HasSuffix(expr, ".toString()")
}

// evName looks a name up: the script's locals, then the project chain
// (lookupOn), then the build's classpath constants and catalogue versions.
func (b *gradleBuild) evName(expr string) (gVal, bool) {
	ev := b.ev
	e := ev.e
	raw := strings.TrimSpace(expr)
	for _, f := range []string{"property(", "project.property(", "findProperty(", "project.findProperty("} {
		if strings.HasPrefix(raw, f) {
			// property("x") as a name: the project chain only.
			return e.lookupOn(ev.target, gradleVarName(raw))
		}
	}
	r := b.evResolve(raw)
	if e.suspectName(r.name) {
		// A write the evaluator does not model may have set it.
		return gVal{}, true
	}
	switch {
	case r.unknown:
		return gVal{}, true
	case r.gradle:
		v, ok := e.gext[r.name]
		if !ok && e.gextWild {
			return gVal{}, true
		}
		return v, ok
	}
	name := r.name
	// ext['x.version'] and extra["x.version"] name the property x.version;
	// x.version and versions['n'] navigate: the entry of a map x when
	// there is one (gEntryKey), else, as before, the property of that name.
	entry := ""
	if dot := strings.IndexByte(name, '.'); dot > 0 && !gradleQuotedProperty(raw) {
		entry = gEntryKey(name[:dot], name[dot+1:])
	}
	on := r.owner
	plain := on == ev.target && !r.explicitProject && !r.ext
	if plain {
		if entry != "" {
			// An entry is a local map's only where the map's own name is
			// visible in that scope: Groovy reads v, then its entry, and a
			// closure Gradle runs later does not see a map declared after
			// it was read (the review of 0.29.315, round 2, R9-1: the
			// entry answered there, g:q:2.0, where Gradle read the
			// project's ext map, g:a:1.0).
			// Where a local map of the name is visible, its entry is that
			// map's or not known: the project is never asked (round 3,
			// G10-1, G10-2: a key the reader does not evaluate, ('k'+'x'),
			// or Kotlin's inner val shadowing an outer one, answered the
			// project's ext or nothing at all).
			if hv, mapOK, ml := ev.findLocal(name[:strings.IndexByte(name, '.')]); mapOK && hv.isMap {
				if v, ok, l := ev.findLocal(entry); ok && l == ml {
					return v, true
				}
				return gVal{}, true
			}
		}
		if v, ok, _ := ev.findLocal(name); ok {
			return v, true
		}
	}
	head, rest, dotted := strings.Cut(name, ".")
	// A name whose head word is a catalogue's, read on a project (plain,
	// or through project., it., a block's parameter, rootProject.): the
	// catalogue answers where that project's lookup reaches it
	// (catalogueScope), whatever the receiver is written as (whole-chunk
	// review round 3, G3-F3: project.libs.kx walked the whole chain, and an
	// ancestor's ext.libs answered for it).
	cat := dotted && !r.ext && on != nil && (e.catalogues[head] || e.catUnread[head] != "")
	var scope gCatScope
	if cat {
		scope = b.catalogueScope(head, on)
	}
	lookup := func(n string) (gVal, bool) {
		switch {
		case !cat:
			return e.lookupIn(on, n, r.ext)
		case scope.localsOnly:
			return gVal{}, false
		}
		return e.lookupUpTo(on, scope.stop, n)
	}
	if entry != "" {
		if v, ok := lookup(entry); ok {
			return v, true
		}
	}
	if v, ok := lookup(name); ok {
		return v, true
	}
	if !plain && !cat {
		return gVal{}, false
	}
	if cat {
		// A catalogue is an extension of the project, and Gradle looks a
		// name up among the locals and the project's own extra properties
		// first (catalogueScope): a head word one of them holds is
		// answered by it, whatever the catalogue holds (whole-chunk review
		// round 1, G-F1; round 2, G2-1, G2-2). The entry it names was not
		// found above, so it is not known.
		if b.evHeadHeld(head, on, plain) {
			return gVal{}, true
		}
		if scope.clash != nil {
			// In a closure Gradle runs at a time the reader cannot place,
			// an ancestor's property may answer instead (G4-1): the file is
			// not read.
			b.evHold(scope.clash, head)
			return gVal{}, true
		}
		if e.catUnread[head] != "" {
			// A catalogue Gradle has and this reader did not read: what it
			// names is not known, and the file is not read (G3-F5, SR-5).
			b.evCatalogueUnread(head, e.catUnread[head], e.catWhy[head])
			return gVal{}, true
		}
		if strings.HasPrefix(rest, "versions.") && !strings.HasSuffix(raw, ".get()") {
			// A catalogue version is a provider: turned into text it is
			// "provider(?)", and only .get() is the version (G-F5).
			return gVal{}, true
		}
	}
	if v, ok := e.staticVars[name]; ok {
		return gVal{s: v, known: true}, true
	}
	if cat && e.maybeDefaultEntry(name) {
		// A version only the default file has, of a catalogue that may be
		// the default one (G5-5): not known.
		b.evCatalogueUnread(head, e.defaultUnknown, errGradleCatalogueNameUnknown)
		return gVal{}, true
	}
	return gVal{}, false
}

// evCatalogueUnread notes that the file the evaluator reads for names a
// catalogue Gradle has that this reader did not read (gEval.catUnread), or
// a name the default catalogue may have (gEval.defaultUnknown), made by the
// settings file settings, for the reason why: nothing is taken from it
// (gradleEvalDeclared), and the log says so, once per file.
func (b *gradleBuild) evCatalogueUnread(head, settings string, why error) {
	ev := b.ev
	if b.probing {
		b.probeHeld = true // pluginRow's alias: no row, no hold
		return
	}
	e := ev.e
	if ev.manifest == "" {
		return // a settings hook or a script plugin: its rows are no file's
	}
	if _, noted := e.catUnreadBy[ev.manifest]; noted {
		return
	}
	if e.catUnreadBy == nil {
		e.catUnreadBy, e.catUnreadWhy = map[string]string{}, map[string]error{}
	}
	if why == nil {
		why = errGradleCatalogueUnread
	}
	e.catUnreadBy[ev.manifest], e.catUnreadWhy[ev.manifest] = settings, why
	if e.t.logger != nil {
		e.t.logger.Warn("a Gradle build file names a version catalogue that was not read; nothing is taken from the file",
			"path", ev.manifest, "catalogue", head, "settings", settings)
	}
}

// evHold notes that the file the evaluator reads for is not read, for the
// reason why, naming the catalogue head (gradleEvalDeclared answers it
// with why), and the log says so, once per file.
func (b *gradleBuild) evHold(why error, head string) {
	ev := b.ev
	if b.probing {
		b.probeHeld = true // pluginRow's alias: no row, no hold
		return
	}
	e := ev.e
	if ev.manifest == "" {
		return // a settings hook or a script plugin: its rows are no file's
	}
	if _, noted := e.held[ev.manifest]; noted {
		return
	}
	if e.held == nil {
		e.held = map[string]error{}
	}
	e.held[ev.manifest] = why
	if e.t.logger != nil {
		e.t.logger.Warn("a Gradle build file names a version catalogue where what it names is not known; nothing is taken from the file",
			"path", ev.manifest, "catalogue", head, "why", why.Error())
	}
}

// evHeadHeld: the evaluator is reading, and head is a local the site sees
// (locals: the name is read plain, with no receiver), or a property that
// answers before the catalogue head names on the project on
// (catalogueScope: in a Groovy script the project's own extra properties
// and gradle.properties, then those of each ancestor up to the first
// project whose evaluation has begun; for a catalogue Gradle would not
// import every ancestor's; in a Kotlin script none), its value known or
// not. Such a name answers before a catalogue of the same name does
// (evName, gradleBuild.accessor). A name that only MAY be held (a project
// on the chain that code the reader does not run may have given any name,
// reached before the name is found; a suspect name) is not held here: the
// catalogue's accessor answers there as it did before, and evName's
// lookups have already said such a name's entries are not known.
func (b *gradleBuild) evHeadHeld(head string, on *gProject, locals bool) bool {
	if b.ev == nil {
		return false
	}
	if locals {
		if _, ok, _ := b.ev.findLocal(head); ok {
			return true
		}
	}
	scope := b.catalogueScope(head, on)
	if scope.localsOnly {
		return false
	}
	e := b.ev.e
	for q := on; q != nil; q = q.parent {
		e.charge(1)
		if _, ok := q.ext[head]; ok {
			return true
		}
		if q.wild {
			return false
		}
		if _, ok := q.props[head]; ok && !gradleConsumedProperty[head] {
			return true
		}
		if q == scope.stop {
			break
		}
	}
	return false
}

// gCatScope is how far a name whose head word is a catalogue's name is
// looked up on a project before the catalogue answers (catalogueScope):
// the project chain up to stop and no further (nil: the whole chain), or
// the locals alone (localsOnly). clash: the name is read in a closure
// Gradle runs at a time the reader cannot place, on a project not yet
// evaluated, and an ancestor of the project holds a property of the name
// (errGradleCatalogueLate), or a write the reader does not model may set
// one there (errGradleCatalogueLateUnmodelled), which answers instead of
// the catalogue if the closure runs before the project is evaluated: what
// the name names is not known, and clash is why.
type gCatScope struct {
	stop       *gProject
	localsOnly bool
	clash      error
}

// catalogueScope: Gradle looks a name up on the project in the order its
// own extra properties (gradle.properties entries among them), its
// extensions, then what it inherits from its parent: the parent's extra
// properties and extensions, and so up (Gradle 9.9.1: an ancestor's
// ext.libs does not hide the imported libs; whole-chunk review round 2,
// G2-1). An imported catalogue is an extension of a project from its
// evaluation on (round 3, G3-F3: a block the root runs on a child before
// the child is evaluated finds no catalogue on the child, and the root's
// ext.libs answers there; in the child's own script the catalogue
// answers): the properties of the project and of each ancestor not yet
// evaluated come before it, up to the first project whose evaluation has
// begun, and that project's own. A catalogue Gradle would not import is no
// extension (the reader reads it by a known difference), and whatever the
// chain holds answers first. In the Kotlin DSL the accessor is a static
// extension property: no extra property or gradle.properties entry hides
// it, only a Kotlin local (G2-2).
//
// Which projects are evaluated is known when the name is read, not when a
// closure Gradle runs later is (whole-chunk review round 4, G4-1: the
// reading time's answer was taken for plugins.withId and the like, and
// gave the root's property where Gradle gives the catalogue). In a closure
// run once every project is configured (gradleConfiguredBlock), and a
// block run from one, every project is evaluated: the project's own
// properties come before the catalogue, as in 0.29.310. In another (the
// plugin listeners, lazy task configuration, gradle.afterProject, a stored
// closure) the project may or may not be evaluated when it runs: its own
// properties come first all the same, and an ancestor that holds the name
// makes the answer depend on that time (clash). That is so only for a
// closure read on a project whose evaluation had not begun (a block the
// root runs on a child): one read while the project is evaluated, or
// after (the project's own script, an afterEvaluate, a closure registered
// in either), runs then or later, when the project's catalogue answers
// before any ancestor's property, and the walk is as at reading time, the
// project its own stop (whole-chunk review round 5, G5-1, G5-2: such a
// closure was judged by the clash rule, and a file Gradle reads the
// catalogue for was not read; N2, N4, N6, N7, Y1, Z1, Z4, Z5, Q1, Q2, Q4).
// A task's configuration closure (tasks.register, named, withType,
// configureEach) keeps the clash rule wherever it is read: when, and
// whether, Gradle runs it is not modelled, and Gradle 9.9.1 declared
// nothing from one (Y3, N8 of round 5), where the reader keeps the row
// with no version; an ancestor's property of the name leaves the file
// unread there, as in 0.29.312. A name the default catalogue may have
// (catalogueMaybe) is looked up as an imported one.
func (b *gradleBuild) catalogueScope(head string, on *gProject) gCatScope {
	ev := b.ev
	e := ev.e
	switch {
	case strings.HasSuffix(ev.file, ".kts"):
		return gCatScope{localsOnly: true}
	case !e.imported[head] && !e.catalogueMaybe(head):
	case ev.inConfigured():
		return gCatScope{stop: on}
	case ev.inLater() && on != nil && (ev.task > 0 || (!on.evaluating && !on.evaluated)):
		return gCatScope{stop: on, clash: e.ancestorHolds(on, head)}
	default:
		for q := on; q != nil; q = q.parent {
			e.charge(1)
			if q.evaluating || q.evaluated {
				return gCatScope{stop: q}
			}
		}
	}
	return gCatScope{}
}

// ancestorHolds: an ancestor of p holds a property name, an extra
// property or a gradle.properties entry the reader read
// (errGradleCatalogueLate); or a write the reader does not model may have
// set one: a write that names this very name (gEval.suspect), one whose
// name is computed (suspectAll: ext["${k}"] = v), or an ancestor any of
// whose names may be set (wild: props.each { k, v -> ext[k] = v })
// (errGradleCatalogueLateUnmodelled: whole-chunk review round 5, G5-2,
// said in its own words, where it was said to be a property a parent
// project holds). nil: none does. It is asked only for a closure read on a
// project whose evaluation had not begun (catalogueScope), where such a
// property answers in Gradle when the closure runs before the project is
// evaluated: what the name names then depends on code the reader does not
// run.
func (e *gEval) ancestorHolds(p *gProject, name string) error {
	unmodelled := e.suspectAll || e.suspect[name]
	for q := p.parent; q != nil; q = q.parent {
		e.charge(1)
		if _, ok := q.ext[name]; ok {
			return errGradleCatalogueLate
		}
		if _, ok := q.props[name]; ok && !gradleConsumedProperty[name] {
			return errGradleCatalogueLate
		}
		unmodelled = unmodelled || q.wild
	}
	if p.parent != nil && unmodelled {
		return errGradleCatalogueLateUnmodelled
	}
	return nil
}

// catalogueHead: the dotted name's head word is a catalogue's name: one
// the reader holds, one Gradle has that it did not read, or one the
// default catalogue may have (catalogueMaybe).
func (e *gEval) catalogueHead(name string) bool {
	head, _, dotted := strings.Cut(name, ".")
	return dotted && (e.catalogues[head] || e.catUnread[head] != "" || e.catalogueMaybe(name))
}

// catalogueMaybe: the settings give the default catalogue a name the
// reader cannot read (defaultUnknown), and name's head word could be it: a
// catalogue's form (DefaultVersionCatalogBuilderContainer's
// [a-z]([a-zA-Z0-9])+), and no catalogue or buildSrc constant the reader
// holds (whole-chunk review round 4, G4-8: such a name named nothing, in
// silence, or an ancestor's property where Gradle gives the catalogue).
// A dotted name's rest must be an entry of the default file too
// (defaultEntry): where the file has none, the build fails if the head is
// the default catalogue, and the head is no catalogue where it builds
// (whole-chunk review round 5, G5-5: coords.w beside a file with no w was
// not read; U8, U8d, Y6). A head word alone (catalogueScope) is asked of
// the form only.
func (e *gEval) catalogueMaybe(name string) bool {
	head, rest, dotted := strings.Cut(name, ".")
	if e.defaultUnknown == "" || e.catalogues[head] || e.catUnread[head] != "" || !gradleCatalogueName.MatchString(head) {
		return false
	}
	if _, isConst := e.staticVars[head]; isConst {
		return false
	}
	return !dotted || e.defaultEntry(rest)
}

// defaultEntry: rest (a name after a catalogue's head word) names an entry
// of the default file, read (gEval.defaultCatalogue): a library or a
// bundle (bundles.x), a version (versions.x) or a plugin (plugins.x), a
// group of them (androidx of androidx.core), or something read from one
// (kx.get). Each alias normalized (gradleAccessor).
func (e *gEval) defaultEntry(rest string) bool {
	if !e.defaultRead {
		return false
	}
	entries := e.defaultEntrySet()
	rest = gradleAccessor(rest)
	e.charge(1 + len(rest))
	if _, ok := entries[rest]; ok {
		return true // an entry, or a group of them
	}
	for i := strings.LastIndexByte(rest, '.'); i > 0; i = strings.LastIndexByte(rest[:i], '.') {
		if entries[rest[:i]] {
			return true // read from an entry (kx.get)
		}
	}
	return false
}

// defaultEntrySet is the default file's entries, read once for the build
// and each charged to the work bound: a library by its alias, a bundle, a
// version or a plugin as bundles.x, versions.x or plugins.x (each alias
// normalized, gradleAccessor), true; each group above one (androidx of
// androidx.core), false. Empty when there is no default file (defaultRead).
func (e *gEval) defaultEntrySet() map[string]bool {
	if e.defaultEntries != nil {
		return e.defaultEntries
	}
	// Each entry (true) and each group above one (false), once.
	e.defaultEntries = map[string]bool{}
	if !e.defaultRead {
		return e.defaultEntries
	}
	sections := gradleTOMLSections(e.defaultCatalogue)
	for _, kind := range []string{"libraries", "bundles", "versions", "plugins"} {
		prefix := kind + "."
		if kind == "libraries" {
			prefix = ""
		}
		for alias := range sections[kind] {
			k := prefix + gradleAccessor(alias)
			e.charge(1 + len(k))
			e.defaultEntries[k] = true
			for i := strings.LastIndexByte(k, '.'); i > 0; i = strings.LastIndexByte(k[:i], '.') {
				if _, seen := e.defaultEntries[k[:i]]; !seen {
					e.defaultEntries[k[:i]] = false
				}
			}
		}
	}
	return e.defaultEntries
}

// maybeDefaultEntry: name is c.rest, c a catalogue the settings create
// that may be the default one (maybeDefault), and rest an entry of the
// default file c does not hold itself (the caller looked it up first): c's
// if c is the default catalogue, and Gradle fails otherwise, so what it
// names is not known (whole-chunk review round 5, G5-5).
func (e *gEval) maybeDefaultEntry(name string) bool {
	head, rest, dotted := strings.Cut(name, ".")
	return dotted && e.maybeDefault[head] && e.defaultEntry(rest)
}

// lookupUpTo is lookupOn's walk from p up to stop and no further (nil:
// the whole chain): each project's own extra properties and
// gradle.properties entries.
func (e *gEval) lookupUpTo(p, stop *gProject, name string) (gVal, bool) {
	if e.suspectName(name) {
		return gVal{}, true
	}
	for q := p; q != nil; q = q.parent {
		e.charge(1)
		if v, ok := q.ext[name]; ok {
			return v, true
		}
		if q.wild {
			return gVal{}, true
		}
		if v, ok := q.props[name]; ok && !gradleConsumedProperty[name] {
			return gVal{s: v, known: true}, true
		}
		if q == stop {
			break
		}
	}
	return gVal{}, false
}

// lookupIn is lookupOn, or with ext the extra properties alone (ext.version
// is no project's version: review 46, H9).
func (e *gEval) lookupIn(p *gProject, name string, ext bool) (gVal, bool) {
	if e.suspectName(name) {
		return gVal{}, true
	}
	if !ext {
		return e.lookupOn(p, name)
	}
	for q := p; q != nil; q = q.parent {
		e.charge(1)
		if v, ok := q.ext[name]; ok {
			return v, true
		}
		if q.wild {
			return gVal{}, true
		}
		if v, ok := q.props[name]; ok && !gradleConsumedProperty[name] {
			return gVal{s: v, known: true}, true
		}
	}
	return gVal{}, false
}

// gEntryKey is where an entry of the map m is held: apart from a property
// named "m.k" (ext['m.k'] = ..), which is another thing (Spring's BOM
// properties are such names; round 11 of the two-pass reader).
func gEntryKey(m, k string) string { return m + "\x01" + k }

// gradleQuotedProperty: ext['..'], extra[".."], project.ext['..'] and the
// like name a property by its whole name.
func gradleQuotedProperty(raw string) bool {
	for _, p := range []string{"ext[", "extra[", "project.ext[", "project.extra[", "rootProject.ext[", "rootProject.extra["} {
		if strings.HasPrefix(raw, p) {
			return true
		}
	}
	return false
}

// lookupOn is a project property lookup (ExtensibleDynamicObject 263-292):
// the bean, the project's own extra properties (storage, then its gradle
// property defaults), then each ancestor's inheritable part (its extra
// properties and their defaults; not its bean properties).
func (e *gEval) lookupOn(p *gProject, name string) (gVal, bool) {
	if e.suspectName(name) {
		return gVal{}, true
	}
	switch name {
	case "version":
		if v, ok := p.bean[name]; ok {
			return v, true
		}
		if p.wild || p.beanOpen {
			// Code the reader does not run may have set it (a plugin
			// not known to leave it alone, build logic): not known to
			// be "unspecified" (review 47, I4).
			return gVal{}, true
		}
		return gVal{s: "unspecified", known: true}, true
	case "group", "description", "status":
		if v, ok := p.bean[name]; ok {
			return v, true
		}
		if p.wild || p.beanOpen {
			return gVal{}, true
		}
	case "name":
		return gVal{s: p.name, known: true}, true
	case "path":
		return gVal{s: p.path, known: true}, true
	case "rootDir":
		return gVal{s: e.root, known: true}, true
	case "projectDir":
		return gVal{s: p.dir, known: true}, true
	}
	for q := p; q != nil; q = q.parent {
		e.charge(1)
		if v, ok := q.ext[name]; ok {
			return v, true
		}
		if q.wild {
			return gVal{}, true
		}
		if v, ok := q.props[name]; ok && !gradleConsumedProperty[name] {
			return gVal{s: v, known: true}, true
		}
	}
	return gVal{}, false
}

// gradleConsumedProperty are the gradle.properties names set on the project
// object instead of its extra properties (assignSelectedPropertiesDirectly).
var gradleConsumedProperty = map[string]bool{"version": true, "group": true, "status": true, "buildDir": true, "description": true, "": true}

// evSet gives a name its value on the project (or the local, the root, the
// gradle object) the assignment names, where it is written.
func (b *gradleBuild) evSet(name string, v gVal) {
	ev := b.ev
	e := ev.e
	ev.sets++
	if ev.poison > 0 || ev.deferred > 0 {
		// Under a condition the reader cannot decide, or in a closure that
		// runs later or never: what it sets is not known from here.
		v = gVal{}
	}
	if !ev.local && (name == "metaClass" || strings.HasPrefix(name, "metaClass.") || strings.Contains(name, ".metaClass")) {
		// A property added to the metaclass (project.metaClass.v = ..) is
		// found by the project's dynamic lookup in a way the reader does
		// not model: every name of the projects it may reach is unknown
		// from here (review 46: never silent).
		switch ev.owner {
		case "root":
			e.setWild(e.projects[":"])
		case "", "gradle":
			e.setWild(ev.target)
		default:
			for _, p := range e.order {
				e.setWild(p)
			}
		}
		return
	}
	inBlock := ev.object > 0 || ev.task > 0 || ev.objBlock
	if ev.owner == "" && !ev.explicit && !ev.local {
		switch {
		case ev.rootExt > 0:
			// rootProject.ext { v = .. }: the root's extra property.
			ev.owner, ev.ownerP, ev.extNS, ev.explicit = "root", e.projects[":"], true, true
		case ev.inExt > 0:
			ev.extNS, ev.explicit = true, true
		}
	}
	if ev.task > 0 && ev.extNS && !ev.projQual && ev.owner == "" {
		// ext.x inside a task's closure: the task's own extra properties
		// (a Task is ExtensionAware, and the closure's delegate answers
		// first).
		return
	}
	switch ev.owner {
	case "gradle":
		e.gext[name] = v
		return
	case "other":
		// x.ext.v or x.v on an object the reader does not know (a loop's
		// element, an alias): the name v, on every project that holds it,
		// is not known from here. A name no project holds changes no value
		// the reader knows (reading it finds nothing, and gives no version).
		tail := name
		if dot := strings.LastIndexByte(tail, '.'); dot >= 0 {
			tail = tail[dot+1:]
		}
		for _, p := range e.order {
			e.charge(1)
			if _, held := p.ext[tail]; held {
				e.setExt(p, tail, gVal{})
			} else if _, held := p.props[tail]; held {
				e.setExt(p, tail, gVal{})
			} else if gradleBeanName[tail] {
				p.bean[tail] = gVal{}
			}
		}
		return
	case "root":
		p := ev.ownerP
		if p == nil {
			p = e.projects[":"]
		}
		if inBlock && ev.eager == 0 {
			v = gVal{}
		}
		if !ev.extNS && gradleBeanName[name] {
			p.bean[name] = v
			return
		}
		e.setExt(p, name, v)
		return
	}
	if ev.local {
		ev.declare(name, v)
		return
	}
	if _, ok, l := ev.findLocal(name); ok && !ev.explicit {
		e.setLocal(l, name, v)
		return
	}
	if inBlock {
		switch {
		case ev.explicit && ev.eager > 0 && ev.object == 0:
			// project.ext.x inside an eager task's closure (task x { }):
			// the closure runs where it is written, and the explicit name
			// is the project's (review 46, H7).
		case ev.explicit:
			v = gVal{}
		default:
			// A plain name in a closure of another object: Gradle looks it
			// up on the closure's delegate first (ConfigureUtil,
			// DELEGATE_FIRST), then on the script's project. A name the
			// project holds may be set through it; which object answers is
			// not known here (review 46: java { v = .. } sets the
			// project's v): unknown. A name the project does not hold is
			// the object's.
			if _, found := e.lookupOn(ev.target, name); !found && !gradleBeanName[name] {
				return
			}
			v = gVal{}
		}
	}
	if !ev.extNS && gradleBeanName[name] {
		ev.target.bean[name] = v
		return
	}
	if dot := strings.IndexByte(name, '.'); dot > 0 && !b.quoted && !v.entry {
		// A dotted write (ext.x.version = ..): Groovy reads ext.x and sets
		// its entry. A map there gets the entry; with no such map the build
		// fails (ExtraPropertiesExtension: no property x): unknown. A local
		// map of the script (def x = [..]; x.version = ..) is the local's.
		if hv, ok, l := ev.findLocal(name[:dot]); ok && hv.isMap && !ev.explicit {
			e.setLocal(l, gEntryKey(name[:dot], name[dot+1:]), gVal{s: v.s, known: v.known, entry: true})
			return
		}
		if hv, found := e.lookupOn(ev.target, name[:dot]); found && hv.isMap {
			name, v.entry = gEntryKey(name[:dot], name[dot+1:]), true
		} else {
			v = gVal{}
		}
	}
	e.setExt(ev.target, name, v)
}

// gradleBeanName are the project's own properties a script assigns without
// ext (Project.setVersion, setGroup, setDescription, setStatus).
var gradleBeanName = map[string]bool{"version": true, "group": true, "description": true, "status": true}

// setExt sets one extra property, counting the names held
// (gradleEvalEntriesMax).
func (e *gEval) setExt(p *gProject, name string, v gVal) {
	if old, had := p.ext[name]; had && (old.s != v.s || !old.known || !v.known) {
		if p.multi == nil {
			p.multi = map[string]bool{}
		}
		p.multi[name] = true
	}
	if _, had := p.ext[name]; !had {
		e.entries++
		if e.entries > gradleEvalEntriesMax {
			e.over = true
			return
		}
	}
	p.ext[name] = v
}

// evOwner works out whose name an assignment's written name is.
func (b *gradleBuild) evOwner(written string) {
	ev := b.ev
	r := b.evResolve(written)
	ev.owner, ev.explicit, ev.extNS, ev.ownerP = "", r.ext || r.explicitProject, r.ext, nil
	ev.projQual = r.explicitProject
	if r.viaAlias {
		ev.aliasName = r.name
	}
	switch {
	case r.unknown:
		ev.owner = "other"
	case r.gradle:
		ev.owner = "gradle"
	case r.owner != nil && r.owner != ev.target:
		ev.owner, ev.ownerP, ev.explicit = "root", r.owner, true
	case r.explicitProject:
		ev.explicit = true
	}
}

// gRef is what a written name names (evResolve): its owner (a project, the
// gradle object, an unknown object), whether it is written on the extra
// properties explicitly (ext.x: never a project's own property such as
// version), and the name.
type gRef struct {
	owner           *gProject
	gradle, unknown bool
	ext             bool
	explicitProject bool
	viaAlias        bool
	name            string
}

// evResolve is the ONE reading of a name's prefixes (review 46, H3/H9/H10):
// project. (repeated), rootProject., project.rootProject. and
// gradle.rootProject. (the root project's), gradle.ext. and gradle. (the
// gradle object's), ext./extra./ext[..]/extra[..] (the extra properties),
// it. and a block's parameter (the project the block runs on), and a local
// that aliases the project, the root or an extra-properties object. A first
// segment that is a local holding something else, or anything not known,
// leaves the owner unknown when more segments follow.
func (b *gradleBuild) evResolve(written string) gRef {
	ev := b.ev
	e := ev.e
	w := strings.TrimSpace(written)
	r := gRef{owner: ev.target}
	inBlock := ev.object > 0 || ev.task > 0
	for {
		switch {
		case strings.HasPrefix(w, "project."):
			w, r.explicitProject = w[len("project."):], true
			continue
		case strings.HasPrefix(w, "rootProject."):
			w, r.owner, r.explicitProject = w[len("rootProject."):], e.projects[":"], true
			continue
		case strings.HasPrefix(w, "gradle.rootProject."):
			w, r.owner, r.explicitProject = w[len("gradle.rootProject."):], e.projects[":"], true
			continue
		case strings.HasPrefix(w, "gradle.ext."):
			r.gradle, r.name = true, gradleVarName(w[len("gradle.ext."):])
			return r
		case strings.HasPrefix(w, "gradle."):
			r.gradle, r.name = true, gradleVarName(w[len("gradle."):])
			return r
		case strings.HasPrefix(w, "ext.") || strings.HasPrefix(w, "extra.") || strings.HasPrefix(w, "ext[") || strings.HasPrefix(w, "extra["):
			r.ext = true
			r.name = gradleVarName(w)
			return r
		case w == "ext" || w == "extra":
			r.ext, r.name = true, ""
			return r
		case !inBlock && strings.HasPrefix(w, "it."):
			w, r.explicitProject = w[3:], true
			continue
		case !inBlock && ev.param != "" && strings.HasPrefix(w, ev.param+"."):
			w, r.explicitProject = w[len(ev.param)+1:], true
			continue
		}
		break
	}
	if dot := strings.IndexByte(w, '.'); dot > 0 {
		if lv, ok, _ := ev.findLocal(w[:dot]); ok {
			switch lv.alias {
			case "project":
				r.explicitProject, r.viaAlias = true, true
				r.name = gradleVarName(w[dot+1:])
				return r
			case "root":
				r.owner, r.explicitProject, r.viaAlias = e.projects[":"], true, true
				r.name = gradleVarName(w[dot+1:])
				return r
			case "ext":
				r.ext, r.viaAlias, r.name = true, true, gradleVarName(w[dot+1:])
				return r
			case "rootext":
				r.owner, r.ext, r.viaAlias, r.name = e.projects[":"], true, true, gradleVarName(w[dot+1:])
				return r
			}
			if !lv.isMap {
				// A local of the script holding something the reader does
				// not know: it may be the project or its ext.
				r.unknown = true
			}
		} else if strings.Contains(w, ".ext.") || strings.Contains(w, ".extra.") || strings.Contains(w, ".extensions.") {
			// p.ext.x on an object the reader does not know.
			r.unknown = true
		} else if inBlock && !strings.Contains(w[:dot], "(") {
			// x.v inside a closure, x no name the reader knows (a loop's
			// element, [ext].each { it.v = .. }): it may be a project or
			// its extra properties (review 46).
			r.unknown = true
		}
	}
	r.name = gradleVarName(w)
	return r
}

// ---- conditions and small expressions.

// evCond decides a condition: 1 true, -1 false, 2 unknown (Groovy truth:
// null, false and "" are false).
func (b *gradleBuild) evCond(toks []gradleTok) int {
	v := b.evExpr(gradleUnparen(toks))
	if !v.known {
		return 2
	}
	if !gTruth(v) {
		return -1
	}
	return 1
}

// evExpr evaluates the expressions a build uses for a version that are
// fixed by Groovy's and Gradle's rules: strings, names, +, ==, !=, !, ?: ,
// a ? b : c, findProperty, hasProperty, property. Anything else is unknown.
func (b *gradleBuild) evExpr(toks []gradleTok) gVal {
	var flat []gradleTok
	for _, t := range toks {
		if t.kind != 'n' {
			flat = append(flat, t)
		}
	}
	if len(flat) > gradleValueTokens {
		return gVal{}
	}
	p := &gExprParser{b: b, toks: flat}
	v := p.ternary()
	if p.pos != len(p.toks) {
		return gVal{}
	}
	return v
}

type gExprParser struct {
	b    *gradleBuild
	toks []gradleTok
	pos  int
}

func (p *gExprParser) peek(text string) bool {
	return p.pos < len(p.toks) && p.toks[p.pos].kind == 'p' && p.toks[p.pos].text == text
}

func (p *gExprParser) peek2(a, b string) bool {
	return p.pos+1 < len(p.toks) && p.toks[p.pos].kind == 'p' && p.toks[p.pos].text == a && p.toks[p.pos+1].kind == 'p' && p.toks[p.pos+1].text == b
}

// gTruth is Groovy truth (Groovy 4.0.33, the one Gradle 9.9.1 runs:
// DefaultTypeTransformation.castToBoolean, offsets 0-38: null is false, a
// Boolean is its value, anything else its asBoolean();
// StringGroovyMethods.asBoolean(CharSequence): a String is true when it is
// not empty, "false" included).
func gTruth(v gVal) bool {
	switch {
	case v.s == "\x00null":
		return false
	case v.isBool:
		return v.s == "true"
	case v.isList:
		return v.s != "0" // a list is true when it is not empty
	}
	return v.s != ""
}

func gBool(c bool) gVal {
	if c {
		return gVal{s: "true", known: true, isBool: true}
	}
	return gVal{s: "false", known: true, isBool: true}
}

func (p *gExprParser) ternary() gVal {
	c := p.equality()
	switch {
	case p.peek2("?", ":"):
		p.pos += 2
		alt := p.ternary()
		if !c.known {
			return gVal{}
		}
		if gTruth(c) {
			return c
		}
		return alt
	case p.peek("?"):
		p.pos++
		a := p.ternary()
		if !p.peek(":") {
			p.pos = len(p.toks) + 1
			return gVal{}
		}
		p.pos++
		alt := p.ternary()
		if !c.known {
			return gVal{}
		}
		if gTruth(c) {
			return a
		}
		return alt
	}
	return c
}

func (p *gExprParser) equality() gVal {
	l := p.sum()
	for p.peek2("=", "=") || p.peek2("!", "=") {
		neg := p.toks[p.pos].text == "!"
		p.pos += 2
		r := p.sum()
		if !l.known || !r.known {
			l = gVal{}
			continue
		}
		// Groovy ==: a String and a Boolean are never equal ('true' ==
		// true is false); null equals only null.
		same := l.s == r.s && l.isBool == r.isBool
		l = gBool(same != neg)
	}
	return l
}

func (p *gExprParser) sum() gVal {
	l := p.unary()
	for p.peek("+") {
		p.pos++
		r := p.unary()
		if !l.known || !r.known || len(l.s)+len(r.s) > gradleInterpolatedLimit {
			l = gVal{}
			continue
		}
		l = gVal{s: l.s + r.s, known: true}
	}
	return l
}

func (p *gExprParser) unary() gVal {
	if p.peek("!") && !p.peek2("!", "=") {
		p.pos++
		v := p.unary()
		if !v.known {
			return v
		}
		return gBool(!gTruth(v))
	}
	return p.atom()
}

// postfix reads what follows a value that the reader evaluates: Kotlin's
// "as String" / "as String?" (a cast that changes nothing a version is), and
// .toBoolean() (StringGroovyMethods.toBoolean, Groovy 4.0.33: the trimmed
// text equalsIgnoreCase "true" or "y", or equals "1").
func (p *gExprParser) postfix(v gVal) gVal {
	for {
		switch {
		case p.pos+1 < len(p.toks) && p.toks[p.pos].kind == 'i' && p.toks[p.pos].text == "as" && p.toks[p.pos+1].kind == 'i':
			p.pos += 2
			if p.peek("?") && !p.peek2("?", ":") {
				p.pos++
			}
		case p.pos+3 < len(p.toks) && p.toks[p.pos].text == "." && p.toks[p.pos+1].text == "toBoolean" && p.toks[p.pos+2].text == "(" && p.toks[p.pos+3].text == ")":
			p.pos += 4
			if !v.known || v.isBool || v.s == "\x00null" {
				return gVal{}
			}
			t := strings.TrimSpace(v.s)
			v = gBool(strings.EqualFold(t, "true") || strings.EqualFold(t, "y") || t == "1")
		default:
			return v
		}
	}
}

func (p *gExprParser) atom() gVal {
	if p.pos >= len(p.toks) {
		p.pos++
		return gVal{}
	}
	t := p.toks[p.pos]
	switch t.kind {
	case 's':
		p.pos++
		if !t.interp {
			return gVal{s: t.text, known: true}
		}
		s, ok := p.b.interpolate(t.text)
		return gVal{s: s, known: ok}
	case 'p':
		if t.text == "(" {
			p.pos++
			v := p.ternary()
			if !p.peek(")") {
				p.pos = len(p.toks) + 1
				return gVal{}
			}
			p.pos++
			return v
		}
		p.pos = len(p.toks) + 1
		return gVal{}
	}
	p.pos++
	name := t.text
	switch name {
	case "true", "false":
		return p.postfix(gVal{s: name, known: true, isBool: true})
	case "null":
		return gVal{s: "\x00null", known: true}
	}
	if p.peek("(") {
		// A call: only the property functions are known.
		close := p.pos
		depth := 0
		for ; close < len(p.toks); close++ {
			if p.toks[close].kind == 'p' && p.toks[close].text == "(" {
				depth++
			} else if p.toks[close].kind == 'p' && p.toks[close].text == ")" {
				depth--
				if depth == 0 {
					break
				}
			}
		}
		args := p.toks[p.pos+1 : min(close, len(p.toks))]
		p.pos = close + 1
		fn := strings.TrimPrefix(strings.TrimPrefix(name, "project."), "rootProject.")
		on := p.b.ev.target
		if strings.HasPrefix(name, "rootProject.") {
			on = p.b.ev.e.projects[":"]
		}
		if len(args) != 1 || args[0].kind != 's' || strings.Contains(args[0].text, "$") {
			return gVal{}
		}
		v, found := p.b.ev.e.lookupOn(on, args[0].text)
		// A name the extra properties, the property files and the project's
		// own properties do not have may still be a task, an extension or a
		// convention of the project (review 46: hasProperty('jar') is true
		// with the java plugin): not known to be absent, so not known.
		bean := gradleBeanName[args[0].text] || args[0].text == "name" || args[0].text == "path"
		switch fn {
		case "findProperty":
			if !found {
				return gVal{}
			}
			return p.postfix(v)
		case "hasProperty":
			switch {
			case found && !v.known:
				return gVal{}
			case found || bean:
				return gBool(true)
			}
			return gVal{}
		case "property":
			if !found {
				return gVal{}
			}
			return p.postfix(v)
		}
		return gVal{}
	}
	v, found := p.b.evName(strings.TrimSuffix(name, ".toBoolean"))
	if strings.HasSuffix(name, ".toBoolean") && p.peek("(") && p.pos+1 < len(p.toks) && p.toks[p.pos+1].text == ")" {
		// x.toBoolean(): the tokenizer joins the name and the method.
		p.pos += 2
		if !found || !v.known || v.isBool {
			return gVal{}
		}
		t := strings.TrimSpace(v.s)
		return gBool(strings.EqualFold(t, "true") || strings.EqualFold(t, "y") || t == "1")
	}
	if !found {
		return gVal{}
	}
	return p.postfix(v)
}

// gradleEvalDeclared is gradleTree.declared by the stages: the rows of one
// build file, from its build's evaluation.
func (t *gradleTree) gradleEvalDeclared(path string) (rows []model.LibyearDep, err error) {
	e := t.evalFor(path)
	// The resolver's calls outside an evaluation (the walk up to the
	// build, stage A, the file's status) have the same bound (review 53,
	// H1): past it nothing is taken from the file.
	defer func() {
		if t.gradleOutsideOver() {
			if t.logger != nil {
				t.logger.Warn("a Gradle build asks more of the file system than one reading does; nothing is taken from it", "path", path, "work", t.fs.outside)
			}
			rows, err = nil, errGradleBuildTooCostly
		}
	}()
	if e.unread != "" {
		rel, err := filepath.Rel(t.root, e.unread)
		if err != nil {
			rel = filepath.Base(e.unread)
		}
		return nil, fmt.Errorf("%w: %s", errGradleBuildPartUnread, filepath.ToSlash(rel))
	}
	if e.over {
		if t.logger != nil {
			t.logger.Warn("a Gradle build asks more evaluation than one reading does; nothing is taken from it", "build", e.root, "work", e.work)
		}
		return nil, errGradleBuildTooCostly
	}
	if e.broken != nil {
		return nil, e.broken
	}
	p, why := e.status(path)
	if p == nil && e.untrustedNamed[path] {
		// A custom build-file name of settings the reader does not trust
		// named it (dropUntrustedNames): not read, as 0.29.316 did not read
		// it, and a failure, so its earlier rows are kept (round 3, L-1).
		return nil, errGradleNameUntrusted
	}
	if p == nil {
		// Not a project's build file (plan D2), or a directory whose
		// status the settings evaluation could not decide (D3): its rows,
		// with no version.
		content, err := t.contentOr(path)
		if err != nil {
			// Not read is not "declares nothing" (whole-chunk review round
			// 1, G-F3: a file over the bound gave no rows and no failure,
			// where before 0.29.294 it was errBuildFileTooLarge). The work
			// bound's refusal is the deferred check's.
			var tooLarge *ManifestTooLargeError
			switch {
			case errors.Is(err, errGradleNotThere):
				return nil, nil
			case errors.Is(err, errGradleBuildTooCostly):
				return nil, err
			case errors.As(err, &tooLarge):
				return nil, errBuildFileTooLarge
			}
			rel, rerr := filepath.Rel(t.root, path)
			if rerr != nil {
				rel = filepath.Base(path)
			}
			return nil, fmt.Errorf("%w: %s", errGradleBuildPartUnread, filepath.ToSlash(rel))
		}
		b, err := readGradleBuildAlone(content, strings.HasSuffix(path, ".kts"))
		if err != nil {
			// Held, past the work bound, or broken: not read, as a held
			// file of a build is not (the whole-branch review of 0.29.315 to
			// 0.29.319, round 1, A-1: the loop's rows were dropped in
			// silence and the others stored).
			return nil, err
		}
		t.noteRepositories(path, b)
		deps := b.libyearDeps()
		for i := range deps {
			deps[i].Version, deps[i].VersionReason, deps[i].VersionSource, deps[i].VersionHosts = "", why, "", nil
		}
		return deps, nil
	}
	if settings := e.catUnreadBy[p.buildFile]; settings != "" {
		// It names a catalogue Gradle has that this reader did not read
		// (evCatalogueUnread; G3-F5): not read is not "declares nothing".
		rel, err := filepath.Rel(t.root, settings)
		if err != nil {
			rel = filepath.Base(settings)
		}
		return nil, fmt.Errorf("%w: %s", e.catUnreadWhy[p.buildFile], filepath.ToSlash(rel))
	}
	if why := e.held[p.buildFile]; why != nil {
		// It names a catalogue where what answers is not known (evHold;
		// G4-1, G4-5): not read is not "declares nothing".
		return nil, why
	}
	m := e.manifests[p.buildFile]
	if m == nil {
		m = &gManifest{}
	}
	// Stages F and G, per project the rows were declared for: the
	// project's platforms and Spring BOMs are the ones declared FOR it, in
	// this file (own) and in any other (a root file's subprojects block);
	// the repositories asked are the ones declared for it, then the
	// settings file's; a Spring BOM's property is the project's property as
	// the evaluation leaves it (projectProperty, evFinal).
	all := &gradleBuild{decls: m.decls, repos: gradleUniqueRepos(m.repos), boms: m.boms, managed: m.managed, plugins: m.plugins}
	t.noteRepositories(path, all)
	if t.pom == nil {
		all.springBootBOM()
		e.applyLocks(all.decls)
		return all.libyearDeps(), nil
	}
	var order []string
	groups := map[string]*gradleBuild{}
	group := func(target string) *gradleBuild {
		g := groups[target]
		if g == nil {
			g = &gradleBuild{}
			for k, r := range m.repos {
				if m.repoTarget[k] == target {
					g.repos = append(g.repos, r)
				}
			}
			if target == p.path {
				g.plugins = m.plugins
			}
			proj := e.projects[target]
			g.evFinal = func(name string) (gVal, bool) { return e.springProperty(proj, name) }
			groups[target] = g
			order = append(order, target)
		}
		return g
	}
	group(p.path)
	for _, d := range m.decls {
		g := group(d.evTarget)
		g.decls = append(g.decls, d)
	}
	for _, d := range m.boms {
		g := group(d.evTarget)
		g.boms = append(g.boms, d)
	}
	for _, d := range m.managed {
		g := group(d.evTarget)
		g.managed = append(g.managed, d)
	}
	var deps []model.LibyearDep
	for _, target := range order {
		g := groups[target]
		g.springBootBOM()
		own := g.platformDecls()
		inherited, shared, unasked := e.fromOtherFiles(filepath.Clean(path), target)
		if len(own)+len(inherited) > 0 {
			var repos []string
			for _, r := range g.repos {
				repos = append(repos, r.fetchable()...)
				unasked = unasked || repositoryUnasked(r.DeclaredRepository)
			}
			t.applyPlatforms(g, own, inherited, uniqueStrings(append(repos, shared...)), unasked)
		}
		// Stage H after the platforms: a version lock state gives is the
		// one in use, whatever a platform recommends.
		e.applyLocks(g.decls)
		deps = append(deps, g.libyearDeps()...)
	}
	return deps, nil
}

// gradleUniqueRepos: a block run on several projects declares its
// repositories once for each; the file declares them once.
func gradleUniqueRepos(in []gradleRepo) []gradleRepo {
	seen := map[string]bool{}
	var out []gradleRepo
	for _, r := range in {
		k := fmt.Sprintf("%#v", r)
		if !seen[k] {
			seen[k] = true
			out = append(out, r)
		}
	}
	return out
}

// fromOtherFiles is what files other than the one being answered declare
// FOR a project: its platforms and Spring BOMs and versions (in the order
// the files were read), and the repositories that serve it (theirs, then
// the settings file's), with whether one of those is never asked.
func (e *gEval) fromOtherFiles(manifest, target string) (platforms []gradleDecl, repos []string, unasked bool) {
	for _, name := range e.mOrder {
		if name == manifest {
			continue
		}
		m := e.manifests[name]
		for _, d := range m.decls {
			if d.platform && (d.evTarget == target || gradleBitHas(d.evTargets, e.projects[target])) {
				platforms = append(platforms, d)
			}
		}
		for _, d := range append(append([]gradleDecl(nil), m.boms...), m.managed...) {
			if d.evTarget == target {
				platforms = append(platforms, d)
			}
		}
		for k, r := range m.repos {
			if m.repoTarget[k] == target {
				repos = append(repos, r.fetchable()...)
				unasked = unasked || repositoryUnasked(r.DeclaredRepository)
			}
		}
	}
	for _, r := range e.settingsRepo {
		repos = append(repos, r.fetchable()...)
		unasked = unasked || repositoryUnasked(r.DeclaredRepository)
	}
	return platforms, repos, unasked
}

// springProperty is a project property as Spring's dependency-management
// plugin reads it when it resolves (a property whose name has a dot, set
// with ext['x.version'] or in gradle.properties): the project's value when
// its evaluation ended. An entry of a map (ext.x = [version: ..]) is no
// property named x.version.
//
// When Spring's plugin reads it is not modelled (the harness cannot run the
// plugin: it is fetched from the plugin portal), so a property the project
// was given more than one value, or one that was not read, is not known
// (as the two-pass reader had it): which of them the plugin sees is not
// settled by Gradle's order alone.
func (e *gEval) springProperty(p *gProject, name string) (gVal, bool) {
	for q := p; q != nil; q = q.parent {
		if v, ok := q.ext[name]; ok {
			if q.multi[name] || v.entry {
				return gVal{}, !v.entry
			}
			return v, true
		}
		if q.wild {
			return gVal{}, true
		}
		if v, ok := q.props[name]; ok {
			return gVal{s: v, known: true}, true
		}
	}
	return gVal{}, false
}
