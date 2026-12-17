// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"

	"github.com/aveloxis/aveloxis/internal/manifest"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/textclean"
)

// The manifest passes (0.29.213): everything an analysis does that READS a
// clone's dependency manifests. (The third pass over a clone, the lockfiles,
// is walkLockfiles in lockfile_scan.go.) They are two walks over the clone,
// one for the dependency names (scanDependencies) and one for the
// declarations with their versions (scanLibyear), and they need nothing but
// the clone, the two knobs, and, for a Maven parent or BOM that is not in
// the clone, the PomSource.
//
// These two functions are those passes. The analysis does not call them: it runs
// them in a child process (manifest_parent.go, manifest_child.go), because
// what they read is written by whoever owns the repository being collected
// and six review rounds each found another way for such text to take a
// reader's time or memory without bound. The child's CPU time and heap are
// limited; this code is not asked to be.

// manifestNames is the first walk's result: language -> name -> count.
type manifestNames map[string]map[string]int

// manifestDeclared is the second walk's result.
type manifestDeclared struct {
	// Deps are the declarations to inventory, each with its manifest's path
	// relative to the clone, after version hygiene and after
	// dependencyManagement entries were taken out of the trees read whole.
	Deps []model.LibyearDep
	// Unused are those entries: notes, not rows.
	Unused []model.LibyearDep
	// Found and Parsed count the manifests claimed and the ones read.
	Found, Parsed int
	Failed        []model.ManifestFailure
	TreeHosts     []model.MavenTreeHosts
	NotWhole      []model.MavenTreeGap
	// Repositories are the package repositories the build files declare.
	Repositories []manifest.DeclaredRepository
	// RemoteNotAsked is how many parent or BOM poms were not asked for
	// because the walk had asked for as many as one analysis may.
	RemoteNotAsked int
}

// errManifestRoot: the clone's root itself could not be read, so nothing was
// visited.
type errManifestRoot struct{ err error }

func (e *errManifestRoot) Error() string { return e.err.Error() }
func (e *errManifestRoot) Unwrap() error { return e.err }

// skippedManifestDir reports whether the walks skip a directory. names is
// the name inventory's walk, which also skips __pycache__ (it always did).
func skippedManifestDir(base string, names bool) bool {
	switch base {
	case "vendor", "node_modules", ".git":
		return true
	case "__pycache__":
		return names
	}
	return false
}

// manifestNamesSkipped is what the name inventory's walk could not use, for
// ONE line per repository (0.29.336). A manifest that could not be parsed,
// and an entry of the clone that could not be read, contribute nothing to
// the inventory. The declaration pass already logs each file it cannot
// parse; what was missing is the inventory's own account: nothing said that
// its counts leave those files out, and an entry the walk could not read
// was not said anywhere. A file no manifest kind claims is not counted, and
// neither is a file refused for its size, which the declaration pass
// records with its size and limit.
type manifestNamesSkipped struct {
	unparsed   int // a manifest kind claimed the file and could not read or parse it
	unreadable int // an entry of the clone the walk could not stat or open
	firstPath  string
	firstErr   string
}

// note counts one skipped entry and keeps the first as the example. The
// text is cut at manifestItemLimit, the bound every other text of a pass's
// frame already has, so the record always fits one.
func (s *manifestNamesSkipped) note(path, cause string) {
	if s.firstPath != "" {
		return
	}
	cut := func(v string) string {
		if len(v) > manifestItemLimit {
			return v[:manifestItemLimit]
		}
		return v
	}
	s.firstPath, s.firstErr = cut(path), cut(cause)
}

// log writes the one line, or nothing when nothing was skipped.
func (s manifestNamesSkipped) log(logger *slog.Logger) {
	if s.unparsed == 0 && s.unreadable == 0 {
		return
	}
	logger.Warn("dependency name inventory: some manifests could not be read or parsed and contributed nothing; the names they declare are not counted",
		"could_not_be_parsed", s.unparsed, "unreadable_entries", s.unreadable,
		"first_file", s.firstPath, "first_error", s.firstErr)
}

// readManifestNames is the name inventory's walk (v0.29.158: walk first,
// write last).
func readManifestNames(workDir string) (manifestNames, manifestNamesSkipped, error) {
	depCounts := manifestNames{}
	var skipped manifestNamesSkipped
	err := filepath.Walk(workDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			if path == workDir {
				// The root itself could not be read: nothing will be
				// visited. Returned, so the previous snapshot stands.
				return err
			}
			skipped.unreadable++
			skipped.note(path, err.Error())
			return nil // one unreadable entry: skipped and counted, the rest is walked
		}
		// Reject symlinks to prevent traversal attacks. A malicious repo can
		// symlink requirements.txt -> /etc/passwd and have host file contents
		// stored as dependency names or sent to package registries.
		if info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		if info.IsDir() {
			if skippedManifestDir(filepath.Base(path), true) {
				return filepath.SkipDir
			}
			return nil
		}
		// The roster says which files the name inventory counts and reads
		// them (manifest.Names): a file no kind claims, and one that cannot
		// be read or parsed, contribute nothing.
		if cloneFileTooLarge(path, info.Size()) {
			return nil // as a file that cannot be read: it contributes nothing
		}
		lang, deps, matched, err := manifest.Names(path)
		if matched && err != nil {
			skipped.unparsed++
			skipped.note(path, err.Error())
		}
		if !matched || err != nil {
			return nil
		}
		if depCounts[lang] == nil {
			depCounts[lang] = make(map[string]int)
		}
		for _, dep := range deps {
			depCounts[lang][dep]++
		}
		return nil
	})
	if err != nil {
		return nil, skipped, &errManifestRoot{err}
	}
	return depCounts, skipped, nil
}

// readManifestDeclarations is the declarations' walk: every manifest the
// roster claims is read, versions are made storable, and Maven's managed
// entries are settled. src may be nil (nothing outside the clone is asked);
// remoteLimit is how many coordinates the walk may ask it for.
func readManifestDeclarations(workDir string, opts manifest.Options, src manifest.PomSource, remoteLimit int, logger *slog.Logger, repoID int64) (*manifestDeclared, error) {
	out := &manifestDeclared{}
	// One walk per scan: it holds the Cargo workspace index, so every
	// Cargo.toml of a workspace inherits from the same root, read once and
	// never above the clone (v0.29.71).
	walk := manifest.NewWalk(workDir, logger)
	defer walk.Close()
	if src != nil {
		// v0.29.182: a Maven parent or BOM that is not in the clone is
		// obtained from the configured Maven repositories, and stored.
		walk.SetPomSource(src)
		walk.SetRemotePomLimit(remoteLimit)
	}
	// v0.27.36: a root-stat failure makes Walk return without visiting
	// anything — silently producing ZERO dependencies for the repo.
	// Per-entry errors are still skipped inside the callback.
	if err := filepath.Walk(workDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			if path == workDir {
				// The root itself could not be read: nothing will be
				// visited. Returned, so the phase stops instead of going on
				// with an inventory of nothing.
				return err
			}
			return nil // one unreadable entry: skipped, the rest is walked
		}
		// Reject symlinks to prevent traversal attacks (see readManifestNames).
		// filepath.Walk lstats every entry and does not descend into a
		// link, and a link is skipped here: every path this walk hands the
		// readers is workDir joined with real names, no link on the way
		// (review 49, X6: so no manifest path the Gradle reader is asked
		// for goes through a link out of the clone; its own resolver,
		// gradle_fs.go, guards the paths a build names).
		if info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		if info.IsDir() {
			if skippedManifestDir(filepath.Base(path), false) {
				return filepath.SkipDir
			}
			return nil
		}
		// The roster is the dispatch (manifest.Walk.Read): every kind that
		// claims the file reads it, under the two knobs. A file no kind
		// claims is not a manifest.
		rel := relativeToClone(workDir, path)
		if cloneFileTooLarge(path, info.Size()) {
			// Not read at all: the file alone is larger than the memory
			// this process has left to it (0.29.214; until then it was read
			// whole between two looks at the limit, and the limit was
			// passed by the size of the file). If it is a manifest it is
			// one that could not be read, and the rest are read.
			// Whether it is one is asked of the walk by the file's path
			// (Walk.DeclaredKind): the file is not opened. The walk, not
			// the roster alone, because a Gradle build file named by its
			// settings (buildFileName, 0.29.317) is a manifest only the
			// build's evaluation can tell.
			kind, claimed := walk.DeclaredKind(path, opts)
			if !claimed {
				return nil
			}
			out.Found++
			logger.Warn("manifest is larger than the memory left to read it in (collection.manifest_read_memory_mb) — not read",
				"kind", kind, "path", textclean.Sanitize(rel), "bytes", info.Size())
			if !wirePathOK(rel) {
				out.Failed = append(out.Failed, model.ManifestFailure{Path: storablePath(rel), Kind: kind, Reason: model.ManifestFailedRead, NoCarry: true})
				return nil
			}
			out.Failed = append(out.Failed, model.ManifestFailure{Path: rel, Kind: kind, Reason: model.ManifestFailedRead})
			return nil
		}
		read := walk.Read(path, opts)
		if !read.Claimed {
			return nil
		}
		out.Found++
		if textclean.WouldChange(rel) {
			// The path is what a manifest's rows are carried by, and two
			// paths the sanitizer would change could become one. Such a
			// manifest is recorded as unread under its sanitized path and
			// neither contributes rows nor carries any.
			out.Failed = append(out.Failed, model.ManifestFailure{
				Path: storablePath(rel), Kind: read.Kind, Reason: model.ManifestFailedRead, NoCarry: true})
			logger.Warn("manifest path cannot be stored unchanged — not read", "kind", read.Kind, "path", storablePath(rel))
			return nil
		}
		if f := read.Failure; f != nil {
			// Recorded, not silent: a manifest that contributes nothing is
			// otherwise indistinguishable from a project that dropped its
			// dependencies. It contributes no declarations this cycle; the
			// replace carries its previous rows by this path instead.
			out.Failed = append(out.Failed, model.ManifestFailure{Path: rel, Kind: f.Kind, Reason: f.Reason})
			if f.Reason == model.ManifestFailedParse {
				logger.Warn("failed to parse "+f.Kind+" versions", "path", path, "error", f.Err)
			} else {
				logger.Warn("failed to read manifest", "kind", f.Kind, "path", path, "error", f.Err)
			}
			return nil
		}
		if item := declarationTooLarge(read.Deps); item != "" {
			// One declaration too long to hand over (manifestItemLimit):
			// nothing could store it. The manifest failed, by name.
			out.Failed = append(out.Failed, model.ManifestFailure{Path: rel, Kind: read.Kind, Reason: model.ManifestFailedParse})
			logger.Warn("manifest holds a declaration too long to store — not read", "kind", read.Kind, "path", rel, "declaration", item)
			return nil
		}
		out.Parsed++
		for i := range read.Deps {
			read.Deps[i].ManifestPath = rel
		}
		out.Deps = append(out.Deps, read.Deps...)
		return nil
	}); err != nil {
		return nil, &errManifestRoot{err}
	}

	// v0.27.71: central version-hygiene choke point. Every parser's
	// output passes through here before resolution, storage, and purl
	// construction — a malformed version (line-continuation backslash,
	// property interpolation, inline-table fragment, monorepo
	// protocol) becomes "" (the honest 'unpinned' pathway) instead of
	// silently defeating OSV version matching and registry lookups.
	// See version_normalize.go for the incident history.
	for i := range out.Deps {
		out.Deps[i].Version = manifest.NormalizeParsedVersion(out.Deps[i].Manager, out.Deps[i].Version)
	}

	// v0.29.183 (summary/70, 4.5, D9): a Maven dependencyManagement entry is
	// not a dependency. In a tree read whole it stops being inventoried: an
	// entry whose version a dependency took is represented by that
	// dependency; one whose version was applied to nothing, and a BOM
	// import's own coordinate, becomes a note. A tree that was not read
	// whole keeps its entries as rows, and is named with the reason.
	mavenManaged := walk.SettleMavenManaged(out.Deps)
	out.Deps, out.Unused = mavenManaged.Kept, mavenManaged.Unused
	// A tree's root, and a declared repository's manifest, are paths of
	// files the walk read on its own (a parent pom): held to the same form
	// as every other path of the pass.
	for _, h := range mavenManaged.TreeHosts {
		out.TreeHosts = append(out.TreeHosts, model.MavenTreeHosts{Root: storablePath(h.Root), Hosts: h.Hosts})
	}
	for _, g := range mavenManaged.NotWhole {
		out.NotWhole = append(out.NotWhole, model.MavenTreeGap{Root: storablePath(g.Root), Reason: g.Reason})
	}
	if len(mavenManaged.Unused)+len(mavenManaged.NotWhole) > 0 {
		logger.Info("maven: dependencyManagement entries",
			"repo_id", repoID, "not_inventoried_unused_or_bom_import", len(mavenManaged.Unused),
			"trees_not_read_whole_entries_kept", len(mavenManaged.NotWhole))
	}
	// v0.27.45 (summary/19 P2, Go C1): go.mod deps whose packages are
	// imported ONLY from _test.go files are test-scope. Ungated: a relabel,
	// which adds no row. Here, in the pass, because it reads the clone's .go
	// files (0.29.214).
	out.Deps = classifyGoModTestOnlyDeps(workDir, out.Deps)
	// v0.29.184: the package repositories this repository's build files
	// declare.
	out.Repositories = walk.DeclaredRepositories()
	for i := range out.Repositories {
		out.Repositories[i].ManifestPath = storablePath(out.Repositories[i].ManifestPath)
	}
	out.RemoteNotAsked = walk.RemotePomsNotAsked()
	return out, nil
}

// The passes over a clone, as the child is asked for them: the two manifest
// walks above, and the lockfile walk (lockfile_scan.go, walkLockfiles).
const (
	manifestPassNames        = "names"
	manifestPassDeclarations = "declarations"
	manifestPassLockfiles    = "lockfiles"
)

// manifestPassesAll is one analysis's reading of its clone, in the order one
// child does it. The lockfiles are last: they are the pass with no largest
// honest input, so a child stopped at its memory limit by a lockfile has
// already handed over the names and the declarations.
var manifestPassesAll = []string{manifestPassNames, manifestPassDeclarations, manifestPassLockfiles}

// cloneReadHeapLimit is the memory limit of the process reading a clone,
// when this process is the child that does (ManifestChildMain sets it); 0 in
// any other process, where no file is too large.
var cloneReadHeapLimit atomic.Int64

// readCostMeasured is the most that reading one file of a kind was MEASURED
// to cost this process, in hundredths of the file's length: its bytes, the
// text made of them, and what its reader builds while it parses, at the
// peak. readCostFactor makes the factor a file is priced at from it. The
// pre-check and the manifest package's read bound both compare THAT with
// the room left, so that a file the reader could not finish within the
// limit is refused up front as one file that could not be read, and the
// rest of the repository is read; a file priced under what it costs is
// read, and the child is stopped at its limit mid-parse, losing every pass
// not yet finished (0.29.215, review round 8).
//
// How each number was measured (0.29.216; operator, 2026-11-21: "the
// read-cost factor per file format seems like it should be raised"). Every
// shape of the kind that its reader reads to a result (the plain file, the
// shapes real tools write, and the shapes built to cost the most a byte:
// entries and keys as short as the format allows) was read through the real
// child under a 256 MiB limit, at a size that pressed the limit: the largest
// that finished, stepping down from one that was stopped. The number is the
// largest, over the kind's shapes, of the heap peak over the file's length
// and of the limit over the length of the smallest file that was stopped.
// Until then the table held the cost of ordinary files alone (a
// package-lock.json 2.6 times its length, a yarn.lock 3, a manifest 3 with
// nothing measured behind it), and a file of short entries was let by and
// stopped the child.
//
// What it is NOT, first: a bound over every file a reader ACCEPTS. It is the
// highest over the shapes measured, and review round 10 found accepted
// shapes that cost more: a lockfile whose entries are almost all dependency
// edges with one-letter names (Cargo.lock 23.6 times its length against a
// factor of 11, uv.lock 21.0 against 9, pdm.lock 29.4 against 10,
// poetry.lock 24.5 against 9, Gemfile.lock 20.6 against 14, renv.lock 35.2
// against 10, gradle.lockfile 19.4 against 8) and a requirements.txt of
// one-letter lines (200 against 100). The numbers were NOT raised for them
// (0.29.217): raising them refuses honest files that fit (a 24.7 MiB
// pnpm-lock.yaml and a 74 MiB package-lock.json were refused at 1,024 MiB,
// the default until 0.29.217, where 0.29.215 read them; the default was
// doubled for that), and what such a file costs is the
// same as the next case costs.
//
// Nor is it a bound for a file its reader rejects. Text that is not a
// lockfile of its kind can cost more before the reader gives up than any
// file the reader accepts (measured: a pnpm-lock.yaml of flow collections
// nested nine thousand deep, 97 times its length, against 30 for the
// costliest that parses). Such a file is let by when it is small enough,
// and the watchdog stops the child at its limit: the reading ends "memory
// limit" and the passes already handed over are kept.
var readCostMeasured = map[string]int64{
	// Lockfiles: every kind the roster reads (TestEveryLockfileKindHasAMeasuredCost).
	"package-lock.json":  882,  // one package holding every dependency; the plain v3 file 670, v1 859
	"yarn.lock":          914,  // v1 entries as short as they come; v1 as yarn writes it 307, berry 368
	"pnpm-lock.yaml":     3041, // keys as short as they come; as pnpm writes it 1160 to 1255, v9 plain 2029
	"bun.lock":           496,
	"poetry.lock":        572,
	"Pipfile.lock":       665,
	"uv.lock":            552,
	"pdm.lock":           636,
	"Cargo.lock":         687,
	"Gemfile.lock":       880,
	"composer.lock":      896,  // the plain file; as composer writes it 134
	"mix.lock":           1221, // one line of tuples; the plain file 512
	"pubspec.lock":       3421, // keys as short as they come; the plain file 1800
	"Package.resolved":   340,
	"packages.lock.json": 1287, // many frameworks; the plain file 624
	"gradle.lockfile":    527,
	"stack.yaml.lock":    3390, // one item with every key; the plain file 2028
	"renv.lock":          636,
	// Manifests. A declaration is a row of some hundreds of bytes however
	// short its line, and the pass holds every row until it ends.
	"requirements.txt": 6620, // names of two or three letters, no version; pinned packages 1326
	"Gemfile":          4062,
	"package.json":     3540, // scoped names with ranges 1095
	"go.mod":           2674, // real module paths 897
	"Cargo.toml":       3249,
	"pom.xml":          958,
	"composer.json":    3390,
	"pubspec.yaml":     3390,
	"build.gradle":     2444,
	"Pipfile":          3613,
	"pyproject.toml":   3390,
	"mix.exs":          1705,
}

// readCostMargin is the one margin over what was measured, as a fraction:
// three halves. PROVISIONAL. The measurements are of the shapes thought of,
// on one machine, under one limit; half again is for the shape that was
// not, and for what the Go runtime holds beyond the heap it reports.
const (
	readCostMarginNum = 3
	readCostMarginDen = 2
)

// readCostUnmeasured is the measured cost taken for a file of a kind with no
// entry above: the costliest measured of its class, a lockfile's for a
// lockfile (none is unmeasured: the test holds the table to the roster) and
// a manifest's for anything else.
func readCostUnmeasured(base string) int64 {
	worst := int64(0)
	_, wantLockfile := lockfileKinds[base]
	for kind, cost := range readCostMeasured {
		if _, isLockfile := lockfileKinds[kind]; isLockfile == wantLockfile && cost > worst {
			worst = cost
		}
	}
	return worst
}

// readCostFactor is how many times its length reading the file at path is
// taken to cost: what was measured for its kind (readCostMeasured), with
// the margin, rounded up to a whole number.
func readCostFactor(path string) int64 {
	base := filepath.Base(path)
	if strings.HasSuffix(base, ".gradle") {
		// Any Groovy Gradle file (a build file a settings file names,
		// Spring's <module>.gradle; a script applied from one) is read by
		// the build.gradle reader, and is priced as one (review of
		// 0.29.317, F4). A Kotlin one keeps the unmeasured price, as
		// build.gradle.kts does: no Kotlin file was measured.
		base = "build.gradle"
	}
	measured, ok := readCostMeasured[base]
	if !ok {
		measured = readCostUnmeasured(base)
	}
	den := int64(100 * readCostMarginDen)
	return (measured*readCostMarginNum + den - 1) / den
}

// readCost is what reading the file at path, of the given length, is taken
// to cost this process.
func readCost(path string, size int64) int64 {
	factor := readCostFactor(path)
	if size > (1<<62)/factor {
		return 1 << 62
	}
	return size * factor
}

// cloneFileTooLarge reports whether a file of the clone is not to be read
// because of its size alone: reading it (readCost) would take more than the
// heap limit leaves this process (the limit less the heap now, after a
// collection when it looks too small).
//
// The watchdog looks at the heap every manifestWatchEvery, and a file is
// read in one call between two looks, so before 0.29.214 the limit was
// passed by the size of whatever file the repository held: a 6 GiB file of
// zeros named requirements.txt, a few megabytes in git, took the child to
// 2 GiB resident at a 256 MiB limit and at a 1,024 MiB one alike (review
// round 7). A file's size is known before it is read.
//
// What the child holds, said honestly. For a file that passes this check
// the heap stays within the limit as far as readCostMeasured is right about
// its kind; where it is not (a file built to cost its reader more than the
// measured files did), the watchdog stops the child within one
// manifestWatchEvery of passing the limit, and what it can allocate in
// that time is what a reader allocates in a tenth of a second (measured at
// about a gigabyte a second for the densest). Resident memory is the heap
// and what the Go runtime keeps beyond it.
func cloneFileTooLarge(path string, size int64) bool {
	_, refused := cloneFileRefusal(path, size)
	return refused
}

// cloneFileRefusal is cloneFileTooLarge's decision with the number it was
// made by (0.29.306): for a file refused, the largest file of its format
// the room it was refused in is enough for (readableLength of that room),
// so that the refusal can be recorded with the file's size and that limit.
// The limit is of the room after the collection, the one the decision was
// taken on; it is less than the file's size, since the file's cost is more
// than the room (0 and 0 for an empty file refused with no room left).
func cloneFileRefusal(path string, size int64) (limit int64, refused bool) {
	heapLimit := cloneReadHeapLimit.Load()
	if heapLimit <= 0 {
		return 0, false
	}
	cost := readCost(path, size)
	if cost <= heapLimit-processHeapBytes() {
		return 0, false
	}
	runtime.GC()
	room := heapLimit - processHeapBytes()
	if cost <= room {
		return 0, false
	}
	return readableLength(path, room), true
}

// readableLength is the largest length of the file at path whose readCost
// fits room: readCost's inverse, rounded down, and 0 when no room is left.
// The one rule for "how large a file of this format may be read now", used
// by the refusal's record and by the read bound (cloneReadRoom).
func readableLength(path string, room int64) int64 {
	if room <= 0 {
		return 0
	}
	return room / readCostFactor(path)
}

// cloneReadRoom is how many bytes of the file at path one read may take in
// this process: the length whose readCost is what the heap limit leaves
// now. It is the bound the manifest package's own reads are held to
// (manifest.SetReadBound, installed by ManifestChildMain), so that a file a
// reader opens for itself (a crate's workspace root, a build's version
// catalogue), which the walk's check above never sees, and a file that grew
// after that check, stop at the same line. It is the rule of
// cloneFileTooLarge, and like it collects before it refuses a file of the
// given size (-1: not known): the answer for one file must not change
// between the roster's read of it and its reader's a moment later because
// of what the first read left to be collected. 0 in a process with no
// limit, which never installs it.
func cloneReadRoom(path string, size int64) int64 {
	limit := cloneReadHeapLimit.Load()
	if limit <= 0 {
		return 0
	}
	room := limit - processHeapBytes()
	if room <= 0 || (size >= 0 && readCost(path, size) > room) {
		runtime.GC()
		room = limit - processHeapBytes()
	}
	if room <= 0 {
		return room
	}
	// The length whose cost is the room: readCost's inverse.
	return readableLength(path, room)
}

// manifestItemLimit is the most text one item of a result may hold: a
// declaration, a name, a lockfile's entry or edge. It is the size the child
// cuts a result's pieces at (manifestPartTarget), so that a piece and one
// more item always fit a frame, whatever the item's bytes cost to encode
// (six for one, at worst). An item past it is text nothing downstream
// stores (a "dependency name" of megabytes); the file it stands in is
// recorded as one that could not be read, by name. Until 0.29.214 such an
// item made the child exit with the protocol status and say nothing.
const manifestItemLimit = int(manifestPartTarget)

// declarationTooLarge names a declaration longer than manifestItemLimit
// ("" when none is).
func declarationTooLarge(deps []model.LibyearDep) string {
	for _, d := range deps {
		if libyearDepBytes(d) > manifestItemLimit {
			name := textclean.Sanitize(d.Name)
			if len(name) > 80 {
				name = name[:80] + "…"
			}
			return name
		}
	}
	return ""
}

// wirePathOK reports whether p is a path inside the clone in the one form
// the passes write: relative, '/'-separated and clean (no empty, "." or
// ".." step), and text that is stored as it is. The parent holds every path
// it is sent to this (cloneRelative).
func wirePathOK(p string) bool {
	if p == "" || p == "." || strings.HasPrefix(p, "/") || filepath.IsAbs(p) || path.Clean(p) != p {
		return false
	}
	if p == ".." || strings.HasPrefix(p, "../") {
		return false
	}
	return !textclean.WouldChange(p)
}

// storablePath is p when it is in that form, and otherwise a spelling of it
// that is: for a record that names the file and carries no row by it.
func storablePath(p string) string {
	if wirePathOK(p) {
		return p
	}
	q := path.Clean(strings.TrimLeft(filepath.ToSlash(textclean.Sanitize(p)), "/"))
	for strings.HasPrefix(q, "../") {
		q = q[3:]
	}
	if q == "" || q == "." || q == ".." {
		return "unnamed"
	}
	return q
}

// presentLockfiles lists the lockfiles the clone holds, by the walk the
// lockfile pass makes and without reading one (0.29.214): the paths the
// stored lockfile rows are held to when the lockfiles themselves go unread.
func presentLockfiles(workDir string) ([]manifestWirePresent, error) {
	var out []manifestWirePresent
	err := eachLockfileOfClone(workDir, func(path, rel string, _ os.FileInfo, storable bool) error {
		// A lockfile at a path that cannot be stored has no stored rows to
		// keep and no name the parent would accept: it is not listed (the
		// lockfile pass records it as one that failed).
		if storable {
			out = append(out, manifestWirePresent{Path: rel, Kind: filepath.Base(path)})
		}
		return nil
	})
	return out, err
}
