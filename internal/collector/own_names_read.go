// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/manifest"
	"github.com/aveloxis/aveloxis/internal/model"
)

// The reading of declared package names (0.30.5,
// collection.own_package_names_compare; MEASURE ONLY).
//
// "Which packages does this repository declare" is answered twice: by the
// distribution worker, from the forge's API, for the manifests at a
// repository's root and one directory down (repo_distribution_manifest); and
// it could be answered by the analysis, which has the whole clone. Before
// anything reads the analysis's answer, the difference is COUNTED: with the
// key on, the child that reads a clone reads, after its passes, the name
// each name-bearing manifest declares for its own package, and the analysis
// compares what it is sent with the worker's stored rows and logs counts
// (own_names_compare.go). Nothing is stored, and no finding, own-package
// list or stored name is read from it.
//
// This file is the child's side (the walk) and the form the result crosses
// in, with the parent's check of it. The contract it is built to:
//
//   - with the key off nothing here runs: the request is the 0.30.4 request,
//     and the child ends after its passes as it did;
//   - with the key on it runs AFTER the last pass's done frame, so the
//     passes' results are whole before its first byte is read, and whatever
//     ends the child from then on (its CPU limit, its memory limit, the
//     parent's clock, a frame the parent refuses) is this reading's failure
//     alone (runManifestChild);
//   - NOTHING of it runs, and nothing is kept for it, while a pass runs:
//     the passes do not look at the request's field. What the reading needs
//     of the Maven trees it works out itself, after the passes, by reading
//     the poms again (ownNamesMavenTrees). Until review round 1 the
//     declarations pass kept the trees' paths for it, and that memory moved
//     what the lockfile pass could read;
//   - it reads under the passes' own rules, through the passes' own
//     functions (SR-17): the walk's skipped directories
//     (skippedManifestDir), no symbolic link followed, every read through
//     the manifest package's one bounded reader (manifest.ReadManifest),
//     which in the child reads no file larger than the memory left
//     (cloneReadRoom, the rule of cloneFileTooLarge), a path sent only in
//     the form the passes send (wirePathOK), and the
//     result in ONE piece, whose list is cut by the charge a pass's piece
//     makes for an item (readOwnNames says how large that piece can be:
//     more than a pass's, and far inside a frame);
//   - no declared name crosses the process boundary: the comparison needs
//     equality and nothing else, so a name travels as the SHA-256 of the
//     text the store would hold for it (ownNameDigest). A name of megabytes
//     costs sixty-four bytes of the piece, and no text a repository's owner
//     wrote as a name reaches the parent or a log line.

// manifestPassOwnNames names the reading in its done frame. It is not one
// of manifestPassesAll and is never in a request's Passes.
const manifestPassOwnNames = "own_names"

// What became of one name-bearing manifest: the states of
// manifestWireOwnName and manifestWireOwnTally.
const (
	// ownNameNamed: its reader gave a name the store holds as it is.
	ownNameNamed = "named"
	// ownNameNotStorable: its reader gave a name the store would hold as no
	// name (db.StoredDeclaredName).
	ownNameNotStorable = "name_not_storable"
	// ownNameNoName: its reader ran and gave no name.
	ownNameNoName = "no_name"
	// ownNameNoReader: its type has no reader of a declared name
	// (manifest.HasDeclaredNameReader). The file is not opened.
	ownNameNoReader = "no_reader"
	// ownNameTooLarge: it was not read, for its size: reading it would
	// take more than the memory limit leaves (the bound on one read).
	ownNameTooLarge = "too_large"
	// ownNameUnreadable: it could not be read, or is not a regular file.
	ownNameUnreadable = "unreadable"
)

// ownNameStates is the fixed vocabulary of the states.
var ownNameStates = []string{ownNameNamed, ownNameNotStorable, ownNameNoName, ownNameNoReader, ownNameTooLarge, ownNameUnreadable}

// How far down the clone a manifest is: the distribution worker lists the
// root and the directories of the root, and nothing deeper.
const (
	ownReachRoot  = "root"
	ownReachFirst = "first_level"
	ownReachDeep  = "deeper"
)

var ownNameReaches = []string{ownReachRoot, ownReachFirst, ownReachDeep}

// The kind of evidence a manifest's declared name is.
const (
	// ownEvidenceRoot: the manifest is at the clone's root.
	ownEvidenceRoot = "root"
	// ownEvidenceMavenModule: a pom.xml, not at the root, that the Maven
	// reader placed in a tree of more than one pom that the reading read
	// whole: a module (or the parent) of a build. Measured for Maven only:
	// no other reader hands out the members of a build. "Read whole" is the
	// reading's verdict, from the clone's files alone: it asks no
	// repository (ownNamesMavenTrees).
	ownEvidenceMavenModule = "maven_module"
	// ownEvidenceMavenModuleNotWhole: the same, in a tree of more than one
	// pom that the reading did NOT read whole. Every build whose parent or
	// imported BOM is outside the clone is here, since the reading asks no
	// repository for one; the analysis's own declarations pass, which
	// does, may have read that build whole.
	ownEvidenceMavenModuleNotWhole = "maven_module_tree_not_whole"
	// ownEvidenceStandalone: any other manifest: one that merely lies in
	// the clone as far as this reading can tell. A workspace member of
	// another ecosystem is counted here.
	ownEvidenceStandalone = "standalone"
	// ownEvidenceMavenNotMeasured: a pom.xml, not at the root, in a
	// reading that does not know the Maven trees (ownModules*): whether it
	// is a module of a build read whole is not known, which is not "it is
	// standalone".
	ownEvidenceMavenNotMeasured = "maven_not_measured"
)

var ownNameEvidences = []string{ownEvidenceRoot, ownEvidenceMavenModule, ownEvidenceMavenModuleNotWhole, ownEvidenceStandalone, ownEvidenceMavenNotMeasured}

// Whether the reading knows the clone's Maven trees (ownNamesMavenTrees).
const (
	// ownModulesMeasured: the reading settled the Maven trees and kept the
	// poms of those of more than one pom.
	ownModulesMeasured = "measured"
	// ownModulesNotSettled: the Maven reader read no tree (the clone's poms
	// declare no dependency, or it holds no pom), so which poms form a
	// build was not worked out.
	ownModulesNotSettled = "maven_trees_not_settled"
	// ownModulesOver: the poms of the trees of more than one pom cost more
	// than the reading keeps of them (ownNamesTreesLimit).
	ownModulesOver = "maven_tree_list_too_large"
)

var ownModulesStates = []string{ownModulesMeasured, ownModulesNotSettled, ownModulesOver}

// manifestWireOwnNames is the reading's whole result, as it crosses.
type manifestWireOwnNames struct {
	// Listed are the name-bearing manifests at the clone's root and one
	// directory down, which is as far as the distribution worker lists: the
	// ones a stored row can be compared with, by path. In the order the
	// walk met them, and as many as fit the piece (NotListed).
	Listed []manifestWireOwnName `json:"listed,omitempty"`
	// Tally counts EVERY name-bearing manifest the walk reached, at any
	// depth, the listed ones included, by type, reach, state and evidence.
	Tally []manifestWireOwnTally `json:"tally,omitempty"`
	// NotListed: manifests at the root or one directory down that are in
	// the tally and not in Listed because the piece was full.
	NotListed int `json:"not_listed,omitempty"`
	// PathsNotStorable: the same, left out because the path is not one the
	// passes send (wirePathOK): the worker's row for such a file, if it has
	// one, is under a cleaned path, and the two cannot be matched.
	PathsNotStorable int `json:"paths_not_storable,omitempty"`
	// Symlinks: entries named as a manifest that are symbolic links, which
	// no walk follows or reads.
	Symlinks int `json:"symlinks,omitempty"`
	// SkippedDirs: directories the walk did not enter, by their name
	// (skippedManifestDir). What they hold is in no count.
	SkippedDirs int `json:"skipped_dirs,omitempty"`
	// WalkErrors: entries of the clone the walk could not look at.
	WalkErrors int `json:"walk_errors,omitempty"`
	// DeepExample is the path of the first named manifest deeper than the
	// worker lists, "" when there is none or its path is not one the passes
	// send.
	DeepExample string `json:"deep_example,omitempty"`
	// Modules says whether the Maven trees are known (ownModules*);
	// MavenTrees is how many trees of more than one pom the reading read
	// whole, and MavenTreesNotWhole how many it did not.
	Modules            string `json:"modules"`
	MavenTrees         int    `json:"builds_read_whole,omitempty"`
	MavenTreesNotWhole int    `json:"builds_not_read_whole,omitempty"`
	// FirstLevelDirs is how many directories the clone's root holds, the
	// clone's own .git not counted; FirstLevelEntriesMax the most entries
	// one of them holds, among those the walk enters. They are what the
	// distribution worker's listing limits are held against: it lists so
	// many of the root's directories and so many entries of each.
	FirstLevelDirs       int `json:"first_level_dirs,omitempty"`
	FirstLevelEntriesMax int `json:"first_level_entries_max,omitempty"`
}

// manifestWireOwnName is one manifest at the root or one directory down.
// Its type is not sent: it is a function of its file name
// (manifest.DeclaredNameManifestType), and the parent works it out.
type manifestWireOwnName struct {
	Path  string `json:"p"`
	State string `json:"s"`
	// Digest is ownNameDigest of the declared name, for a manifest that is
	// named, and "" for every other.
	Digest   string `json:"d,omitempty"`
	Evidence string `json:"e"`
}

// manifestWireOwnTally is how many manifests of one type, reach, state and
// evidence the walk reached.
type manifestWireOwnTally struct {
	Type     string `json:"t"`
	Reach    string `json:"r"`
	State    string `json:"s"`
	Evidence string `json:"e"`
	N        int    `json:"n"`
}

// ownNameDigest is what a declared name travels as: the SHA-256 of the text
// the store holds for it, in lower-case hexadecimal. Two names are the same
// stored name exactly when their digests are equal (but for a collision of
// the hash); the parent takes the digest of a stored name and compares.
func ownNameDigest(stored string) string {
	sum := sha256.Sum256([]byte(stored))
	return hex.EncodeToString(sum[:])
}

// ownNameDigestLen is the length of a digest as sent.
const ownNameDigestLen = 2 * sha256.Size

// ownNamesTreesLimit is the most the reading keeps of the paths of the poms
// of the Maven trees of more than one pom, in bytes of path text and string
// headers (manifest.Walk.KeepMavenTrees): one piece of a result
// (manifestPartTarget), the allowance the child already has beside whatever
// it is reading.
//
// What it bounds: the memory the reading holds from the moment its Maven
// walk is closed to its end, while it walks the clone for the names (each
// kept path is a string of its own and is held once, in one of two sorted
// slices, so text and header are all it costs); and the work of keeping and
// sorting them. What it does NOT bound: the Maven reader's own time and
// memory while it reads the poms, which nothing counted bounds here or in
// the declarations pass: the child's CPU and memory limits do, and a reading
// they stop is this reading's failure alone. A list over the limit is not
// kept at all, and every pom below the root then says "not measured"
// (ownModulesOver). A build's poms are kilobytes of this (663 poms at forty
// bytes a path cost under forty kilobytes).
//
// A variable so that a test can reach it with a small clone.
var ownNamesTreesLimit = int(manifestPartTarget)

// ownNamesBuildPoms is the fewest poms a Maven tree has to be a build with
// modules: a pom on its own is a tree of one, no build names it a module,
// and it is a root manifest or a standalone one whatever the reader makes
// of it.
const ownNamesBuildPoms = 2

// ownNamesModules is what the reading knows of the clone's Maven trees: the
// poms of the trees of more than one pom, read whole and not.
type ownNamesModules struct {
	state string
	// whole and notWhole are those poms' paths, relative to the clone, each
	// in byte order; wholeTrees and notWholeTrees how many trees they are.
	whole, notWhole           []string
	wholeTrees, notWholeTrees int
}

// take keeps what the walk kept of its Maven trees.
func (m *ownNamesModules) take(kept manifest.MavenTreesKept) {
	switch {
	case kept.Over:
		m.state = ownModulesOver
	case !kept.Settled:
		m.state = ownModulesNotSettled
	default:
		m.state = ownModulesMeasured
		for _, tree := range kept.Trees {
			if tree.Whole {
				m.wholeTrees++
				m.whole = append(m.whole, tree.Poms...)
			} else {
				m.notWholeTrees++
				m.notWhole = append(m.notWhole, tree.Poms...)
			}
		}
		sort.Strings(m.whole)
		sort.Strings(m.notWhole)
	}
}

// evidence is what a pom below the root is, by its path inside the clone.
func (m *ownNamesModules) evidence(rel string) string {
	if m.state != ownModulesMeasured {
		return ownEvidenceMavenNotMeasured
	}
	if _, found := slices.BinarySearch(m.whole, rel); found {
		return ownEvidenceMavenModule
	}
	if _, found := slices.BinarySearch(m.notWhole, rel); found {
		return ownEvidenceMavenModuleNotWhole
	}
	return ownEvidenceStandalone
}

// ownNamesMavenTrees works out the clone's Maven trees for the reading,
// INSIDE the reading: after the last pass's done frame, when every result
// of the analysis is final. Nothing of it is kept from the declarations
// pass (review round 1 of 0.30.5; operator, 2026-12-27: "measure it in the
// last step").
//
// It is the Maven reader's own answer, by the functions the declarations
// pass uses (SR-17: no second model of what a tree or "read whole" is):
// every file the roster claims as a pom (manifest.DeclaredKind) is read
// through the walk (manifest.Walk.Read), under the passes' walk rules (no
// symbolic link, the skipped directories, a path that can be stored), and
// the trees are settled by manifest.Walk.SettleMavenManaged, which the walk
// was asked to keep (KeepMavenTrees).
//
// ONE thing differs from the declarations pass, and it is said wherever the
// result is: the walk has NO PomSource. The reading asks the analysis for
// nothing (it may send one piece and one done frame), so a parent or an
// imported BOM that is not in the clone is not obtained, and a tree that
// needs one is not read whole HERE although the declarations pass, which
// asks the configured repositories, may have read it whole. Such a tree's
// poms are counted apart (ownEvidenceMavenModuleNotWhole), never as
// standalone.
//
// The walk logs nowhere (a nil logger): the reading sends no log frame.
//
// Cost and bounds. The poms are read a second time, with everything the
// Maven reader costs: that reader's time and memory have no counted bound
// (internal/manifest, pom_tree.go, "What bounds the reading of a build
// tree"), and are held by the child's CPU limit, its memory limit and the
// parent's clock, all of which the passes have already drawn on. A reading
// they end is one WARN and no line; no pass's result can change, because
// every pass is done. Each read is manifest.ReadManifest's, so no file is
// read that is larger than the memory left (cloneReadRoom), and the Maven
// reader's own reads keep manifest.MaxBuildFileBytes. The declared
// dependencies of the poms are held until the settling, as the
// declarations pass holds them (the memory limit); what is kept afterwards
// is bounded by ownNamesTreesLimit, and the walk, with every model it
// built, is let go before the names are read.
//
// The error is an *errManifestRoot: the clone's root could not be read.
func ownNamesMavenTrees(workDir string) (*ownNamesModules, error) {
	walk := manifest.NewWalk(workDir, nil)
	// Close is what a walk's owner owes it (manifest.Walk.Close). Today it
	// closes only what the Gradle reader holds open, and this walk reads no
	// Gradle file, so it releases nothing here: it stays so that the walk
	// is let go by its own rule whatever it comes to hold.
	defer walk.Close()
	walk.KeepMavenTrees(ownNamesTreesLimit, ownNamesBuildPoms)
	// The pom kind reads a pom the same whatever the analysis's knobs are
	// (no gate, and its reader takes none), so the reading is handed none.
	var opts manifest.Options
	var deps []model.LibyearDep
	err := filepath.Walk(workDir, func(p string, info os.FileInfo, err error) error {
		if err != nil {
			if p == workDir {
				return err // the root itself: nothing will be visited
			}
			return nil
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return nil
		}
		if info.IsDir() {
			// The declarations pass's rule (false), because the poms this
			// walk reads stand for that pass's. What the rule decides here
			// is small: which poms' dependencies are handed to the
			// settling, and so only whether it settles at all. Which poms
			// form a tree is the Maven reader's own index of the clone.
			if skippedManifestDir(filepath.Base(p), false) {
				return filepath.SkipDir
			}
			return nil
		}
		// A pipe or a device is never opened: a read of one may not return.
		if kind, claimed := manifest.DeclaredKind(p, opts); !claimed || kind != manifest.PomKind || !info.Mode().IsRegular() {
			return nil
		}
		if !wirePathOK(relativeToClone(workDir, p)) {
			return nil // as the declarations pass: such a pom contributes no row
		}
		// A pom that could not be read declares nothing here (the pom
		// kind's reader hands back no declaration with its error), and the
		// settling says what that makes of its tree. The declarations are
		// handed over without their manifest's path: the settling reads
		// that only after it has handed the trees over, for the versions,
		// which the reading does not take.
		deps = append(deps, walk.Read(p, opts).Deps...)
		return nil
	})
	if err != nil {
		return nil, &errManifestRoot{err}
	}
	walk.SettleMavenManaged(deps)
	m := &ownNamesModules{}
	m.take(walk.MavenTrees())
	return m, nil
}

// ownNamesGitDir is the directory a clone keeps its repository in.
const ownNamesGitDir = ".git"

// ownTallyKey is one line of the tally.
type ownTallyKey struct{ typ, reach, state, evidence string }

// readOwnNames is the reading: the Maven trees first (ownNamesMavenTrees),
// then one walk over the clone under the passes' rules, every name-bearing
// manifest counted, and those at the clone's root and one directory down
// listed with the digest of their declared name. The error is an
// *errManifestRoot: the clone's root could not be read.
//
// Cost. The names' walk visits each entry of the clone once. A file is
// opened only when its name is a manifest's and its type has a name reader;
// it is read once, whole, under the bounds above, and let go before the
// next. Each reader is linear in the text (declared_name.go; the two that
// use a regular expression use Go's, which does not backtrack). What is
// kept is the tally (at most one line for each combination of type, reach,
// state and evidence) and the list.
//
// The list is cut by a CHARGE, not by its encoded size: an item is charged
// as a pass's piece charges one (manifestPartWriter.add: its text at four
// bytes for three, and manifestItemOverhead), against half a piece
// (manifestPartTarget / 2) for each of the two reaches, and the item that
// uses a reach's room up is still listed. So the list is at most about a
// piece by its charge; ENCODED it can be larger, because JSON writes some
// bytes of a path as six ('<', '>', '&'): at most four and a half times a
// piece for the paths, which with the tally is under five pieces
// (manifestPartTarget) and under a third of a frame (manifestFrameLimit,
// sixteen pieces). The charge protects the frame: a reading whose piece did
// not fit one would end the child with nothing sent. It also bounds what the
// parent holds of the reading, which is that one frame.
func readOwnNames(workDir string) (*manifestWireOwnNames, error) {
	modules, err := ownNamesMavenTrees(workDir)
	if err != nil {
		return nil, err
	}
	out := &manifestWireOwnNames{Modules: modules.state, MavenTrees: modules.wholeTrees, MavenTreesNotWhole: modules.notWholeTrees}
	tally := map[ownTallyKey]int{}
	// The first directories, for the worker's listing limits: firstDir is
	// the one the walk is in, and firstDirEntries how many entries of it
	// were met.
	firstDir, firstDirEntries := "", 0
	// The list's room, by reach: half the piece for the manifests at the
	// root and half for those one directory down, so that a repository of
	// thousands of first directories, which the walk meets in the order of
	// their names, does not crowd its root manifests out of the list.
	listRoom := map[string]int{ownReachRoot: int(manifestPartTarget) / 2, ownReachFirst: int(manifestPartTarget) / 2}
	err = filepath.Walk(workDir, func(p string, info os.FileInfo, err error) error {
		// An entry of a first directory, whatever it is and whether or not
		// it can be looked at: counted for that directory, and the largest
		// count kept.
		if dir, rest, below := strings.Cut(strings.TrimPrefix(strings.TrimPrefix(p, workDir), string(filepath.Separator)), string(filepath.Separator)); below && !strings.Contains(rest, string(filepath.Separator)) {
			if dir != firstDir {
				firstDir, firstDirEntries = dir, 0
			}
			if firstDirEntries++; firstDirEntries > out.FirstLevelEntriesMax {
				out.FirstLevelEntriesMax = firstDirEntries
			}
		}
		base := filepath.Base(p)
		// A directory of the root, entered or not and readable or not: the
		// worker's listing counts it. (A directory that cannot be read is
		// handed over once, with its error and what it is; its entries are
		// not known and are not counted.) The clone's own .git is in no
		// listing of a forge.
		if info != nil && info.IsDir() && filepath.Dir(p) == workDir && base != ownNamesGitDir {
			out.FirstLevelDirs++
		}
		if err != nil {
			if p == workDir {
				return err // the root itself: nothing will be visited
			}
			out.WalkErrors++
			return nil
		}
		// Reject symlinks, as every walk over a clone does (readManifestNames
		// says why). One named as a manifest is counted: the worker's
		// listing passes over a link too, and a file that became one since
		// its scan is a stored row with no file here.
		if info.Mode()&os.ModeSymlink != 0 {
			if manifest.DeclaredNameManifestType(base) != "" {
				out.Symlinks++
			}
			return nil
		}
		if info.IsDir() {
			if skippedManifestDir(base, false) {
				out.SkippedDirs++
				return filepath.SkipDir
			}
			return nil
		}
		typ := manifest.DeclaredNameManifestType(base)
		if typ == "" {
			return nil
		}
		rel := relativeToClone(workDir, p)
		depth := strings.Count(rel, "/")
		reach := ownReachDeep
		switch depth {
		case 0:
			reach = ownReachRoot
		case 1:
			reach = ownReachFirst
		}
		evidence := ownEvidenceStandalone
		switch {
		case depth == 0:
			evidence = ownEvidenceRoot
		case manifest.IsPomManifest(base):
			evidence = modules.evidence(rel)
		}
		state, digest := ownNameOf(p, rel, info)
		tally[ownTallyKey{typ, reach, state, evidence}]++
		storable := wirePathOK(rel)
		if reach == ownReachDeep {
			if state == ownNameNamed && out.DeepExample == "" && storable {
				out.DeepExample = rel
			}
			return nil
		}
		// At the root or one directory down: listed, for the comparison by
		// path, while its half of the piece has room. The size is counted
		// as a pass's piece counts an item (manifestPartWriter.add).
		switch {
		case !storable:
			out.PathsNotStorable++
		case listRoom[reach] <= 0:
			out.NotListed++
		default:
			out.Listed = append(out.Listed, manifestWireOwnName{Path: rel, State: state, Digest: digest, Evidence: evidence})
			listRoom[reach] -= (len(rel)+len(digest))*4/3 + manifestItemOverhead
		}
		return nil
	})
	if err != nil {
		return nil, &errManifestRoot{err}
	}
	keys := make([]ownTallyKey, 0, len(tally))
	for k := range tally {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		return a.typ+"\x00"+a.reach+"\x00"+a.state+"\x00"+a.evidence < b.typ+"\x00"+b.reach+"\x00"+b.state+"\x00"+b.evidence
	})
	for _, k := range keys {
		out.Tally = append(out.Tally, manifestWireOwnTally{Type: k.typ, Reach: k.reach, State: k.state, Evidence: k.evidence, N: tally[k]})
	}
	return out, nil
}

// ownNameOf reads the declared name of the manifest at path (rel inside the
// clone) and says what became of it; the digest is of a name that is named,
// and "" otherwise.
func ownNameOf(path, rel string, info os.FileInfo) (state, digest string) {
	if !manifest.HasDeclaredNameReader(rel) {
		return ownNameNoReader, "" // not opened: nothing would be read from it
	}
	if !info.Mode().IsRegular() {
		// A pipe or a device is never opened: a read of one may not return.
		return ownNameUnreadable, ""
	}
	// The one bounded read of the manifest package. In the child it refuses,
	// from the file's length and before any of it is read, a file whose
	// reading would cost more than the memory limit leaves now
	// (cloneReadRoom, installed by ManifestChildMain: the rule of
	// cloneFileTooLarge, by which the passes' walks refuse a file). The
	// walks ask cloneFileTooLarge as well, to record the refusal with its
	// numbers; this reading only counts it, so the one check decides.
	data, err := manifest.ReadManifest(path)
	var tooLarge *manifest.ManifestTooLargeError
	switch {
	case errors.As(err, &tooLarge):
		return ownNameTooLarge, ""
	case err != nil:
		return ownNameUnreadable, ""
	}
	// The name as the worker's scanner reads it (the same function, handed
	// the path and the text), and as the store would hold it.
	stored, notStorable := db.StoredDeclaredName(manifest.DeclaredName(rel, string(data)))
	switch {
	case notStorable:
		return ownNameNotStorable, ""
	case stored == "":
		return ownNameNoName, ""
	}
	return ownNameNamed, ownNameDigest(stored)
}

// ownNamesRead is the reading as the analysis holds it, checked.
type ownNamesRead struct {
	// listed are the manifests at the root and one directory down, by path.
	listed map[string]manifestWireOwnName
	// tally is every manifest the walk reached, as sent.
	tally                                                          []manifestWireOwnTally
	notListed, pathsNotStorable, symlinks, skippedDirs, walkErrors int
	deepExample                                                    string
	modules                                                        string
	mavenTrees, mavenTreesNotWhole                                 int
	firstLevelDirs, firstLevelEntriesMax                           int
}

// checkOwnNames holds what the child sent to what the reading sends, as
// manifestCheck holds a pass's pieces: the child is this program, and what
// it read was written by the repository's owner. A path is one inside the
// clone, at the depth the list is of, named as a manifest; a state, a
// reach, an evidence, a type and the modules' state are ones this program
// has; a digest is one, exactly where a name is; and the counts are counts
// that agree with each other.
func checkOwnNames(w *manifestWireOwnNames) (*ownNamesRead, error) {
	if w.NotListed < 0 || w.PathsNotStorable < 0 || w.Symlinks < 0 || w.SkippedDirs < 0 || w.WalkErrors < 0 || w.MavenTrees < 0 || w.MavenTreesNotWhole < 0 ||
		w.FirstLevelDirs < 0 || w.FirstLevelEntriesMax < 0 {
		return nil, errors.New("a count of the declared names is not a count")
	}
	if !slices.Contains(ownModulesStates, w.Modules) || (w.Modules != ownModulesMeasured && w.MavenTrees+w.MavenTreesNotWhole != 0) {
		return nil, fmt.Errorf("the Maven trees' state is not one the reading gives (%q, %d trees read whole, %d not)", w.Modules, w.MavenTrees, w.MavenTreesNotWhole)
	}
	// evidenceFits: the evidence is one the reading gives a manifest at
	// that reach which may be a pom.xml (pom), may be another file (other),
	// or either (a line of the tally of the type both have).
	measured := w.Modules == ownModulesMeasured
	evidenceFits := func(evidence, reach string, pom, other bool) bool {
		switch evidence {
		case ownEvidenceRoot:
			return reach == ownReachRoot
		case ownEvidenceStandalone:
			return reach != ownReachRoot && (other || measured)
		case ownEvidenceMavenModule:
			return reach != ownReachRoot && pom && measured && w.MavenTrees > 0
		case ownEvidenceMavenModuleNotWhole:
			return reach != ownReachRoot && pom && measured && w.MavenTreesNotWhole > 0
		case ownEvidenceMavenNotMeasured:
			return reach != ownReachRoot && pom && !measured
		}
		return false
	}
	types := manifest.DeclaredNameManifestTypes()
	read := &ownNamesRead{listed: make(map[string]manifestWireOwnName, len(w.Listed)), tally: w.Tally,
		notListed: w.NotListed, pathsNotStorable: w.PathsNotStorable, symlinks: w.Symlinks, skippedDirs: w.SkippedDirs, walkErrors: w.WalkErrors,
		modules: w.Modules, mavenTrees: w.MavenTrees, mavenTreesNotWhole: w.MavenTreesNotWhole,
		firstLevelDirs: w.FirstLevelDirs, firstLevelEntriesMax: w.FirstLevelEntriesMax}

	// The tally: every line once, of this program's words, a count above 0.
	tallied := map[ownTallyKey]int{}
	withinReach := 0
	for _, line := range w.Tally {
		key := ownTallyKey{line.Type, line.Reach, line.State, line.Evidence}
		// The pom's type is also the type of Gradle's build files: whether
		// a line of that type is of poms is not told by the type, so such
		// a line is held to what either may be. A line of another type is
		// of no pom.
		if _, twice := tallied[key]; twice || line.N <= 0 || !slices.Contains(types, line.Type) || !slices.Contains(ownNameReaches, line.Reach) ||
			!slices.Contains(ownNameStates, line.State) || !evidenceFits(line.Evidence, line.Reach, line.Type == ownNamePomType, true) {
			return nil, fmt.Errorf("a line of the declared names' tally is not one the reading gives, or not once (%+v)", line)
		}
		tallied[key] = line.N
		if line.Reach != ownReachDeep {
			var ok bool
			if withinReach, ok = addCount(withinReach, line.N); !ok {
				return nil, errors.New("the declared names' tally does not add up to a count")
			}
		}
	}

	// The list: each path once, inside the clone, no deeper than the list
	// is of, and counted in the tally under what it says of itself.
	listedOf := map[ownTallyKey]int{}
	for _, l := range w.Listed {
		base := path.Base(l.Path)
		typ := manifest.DeclaredNameManifestType(base)
		depth := strings.Count(l.Path, "/")
		reach := ownReachFirst
		if depth == 0 {
			reach = ownReachRoot
		}
		_, twice := read.listed[l.Path]
		// Two rules are not written here because the ones below hold them.
		// A state must be one of ownNameStates: the item is counted under
		// its state, and the tally, which is held to that list, has no line
		// for another. A path must be named as a manifest: a file that is
		// none has no name reader, so it could only say "no reader", and it
		// would then be counted under no type, which the tally has no line
		// for either. (Each was written out, and the mutant that removed it
		// was not seen by any test: the line decided nothing.)
		switch {
		case twice, !cloneRelative(l.Path), depth > 1,
			!evidenceFits(l.Evidence, reach, manifest.IsPomManifest(base), !manifest.IsPomManifest(base)),
			(l.State == ownNameNoReader) != !manifest.HasDeclaredNameReader(base),
			(l.State == ownNameNamed) != (l.Digest != ""),
			l.Digest != "" && !isOwnNameDigest(l.Digest):
			return nil, fmt.Errorf("a manifest listed with its declared name is not one the reading lists, or not once (path %q, state %q, evidence %q)", l.Path, l.State, l.Evidence)
		}
		read.listed[l.Path] = l
		listedOf[ownTallyKey{typ, reach, l.State, l.Evidence}]++
	}
	for key, n := range listedOf {
		if n > tallied[key] {
			return nil, fmt.Errorf("more manifests are listed than the tally counts (%+v: %d listed, %d counted)", key, n, tallied[key])
		}
	}
	if sum, ok := addCount(len(w.Listed), w.NotListed); !ok || sum > withinReach || withinReach-sum != w.PathsNotStorable {
		return nil, fmt.Errorf("the declared names' counts do not add up: %d manifests at the root and one directory down, %d listed, %d not listed, %d at a path that cannot be stored",
			withinReach, len(w.Listed), w.NotListed, w.PathsNotStorable)
	}
	if e := w.DeepExample; e != "" {
		if !cloneRelative(e) || strings.Count(e, "/") < 2 || manifest.DeclaredNameManifestType(path.Base(e)) == "" {
			return nil, fmt.Errorf("the example of a deeper manifest is not one (%q)", e)
		}
		read.deepExample = e
	}
	return read, nil
}

// ownNamePomType is the manifest type of a pom.xml.
var ownNamePomType = manifest.DeclaredNameManifestType("pom.xml")

// isOwnNameDigest reports whether d is a digest as ownNameDigest writes one.
func isOwnNameDigest(d string) bool {
	if len(d) != ownNameDigestLen {
		return false
	}
	for i := 0; i < len(d); i++ {
		if c := d[i]; (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
