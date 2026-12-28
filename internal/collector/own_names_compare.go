// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/manifest"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform/github"
	"github.com/aveloxis/aveloxis/internal/safego"
	"github.com/aveloxis/aveloxis/internal/textclean"
)

// The comparison of declared package names (0.30.5,
// collection.own_package_names_compare; MEASURE ONLY): what the analysis
// read from the clone (own_names_read.go) against what the distribution
// worker stored for the repository (repo_distribution_manifest), as counts
// in ONE INFO line per analysed repository.
//
// It reads and it logs. It writes nothing, and nothing reads its result: not
// a phase, not the analysis result, not the coverage record, not a strike.
// A side it cannot read is a WARN and NO line for that repository: a line
// with one side missing would count "the worker has none" or "the clone
// declares none" where the truth is "not known" (SR-5). A shutdown is
// silent. A panic in it is recovered and logged, and is the measurement's
// failure alone: the analysis goes on to its last line.

// ownNamesLineMessage is the message of the one line.
const ownNamesLineMessage = "own package names: the analysis compared with the distribution worker"

// The two WARN messages: each is "no comparison for this repository".
const (
	ownNamesNotReadMessage    = "own package names: the manifests' declared names were not read — no comparison for this repository"
	ownNamesWorkerReadMessage = "own package names: the distribution worker's rows could not be read — no comparison for this repository"
)

// ownNamesModuleMeasure is the line's fixed statement of what "a module of
// a build" was measured for, and how.
const ownNamesModuleMeasure = "maven, from the clone's files alone (no repository is asked)"

// ownNamesSettingMessage is the message of the start-up line.
const ownNamesSettingMessage = "own package names compare"

// LogOwnPackageNamesCompare says, once, at a scheduler's start, the
// EFFECTIVE value of collection.own_package_names_compare: the value the
// analyses it starts will be built with (NewAnalysisPhases reads the same
// field). on=false is the default: no clone is read for declared names and
// no comparison line is written.
//
// It is written by every scheduler at its start, whatever the key says, and
// must not be what stops one: a scheduler with no collection config at all
// is told "off", which is what its analyses would be built with.
func LogOwnPackageNamesCompare(logger *slog.Logger, cc *config.CollectionConfig) {
	logger.Info(ownNamesSettingMessage,
		"on", cc != nil && cc.OwnPackageNamesCompare,
		"what", "measure only: with on=true each analysis logs one INFO line of counts (\""+ownNamesLineMessage+"\"); nothing is stored and no finding changes")
}

// workerManifestRows reads the distribution worker's manifest rows of one
// repository. The store the analysis writes to has it
// (db.GetRepoDistributionManifests).
type workerManifestRows interface {
	GetRepoDistributionManifests(ctx context.Context, repoID int64) (*db.RepoDistributionManifests, error)
}

// compareOwnPackageNames is the comparison for one analysed repository. It
// returns nothing: what it finds is the line, and what it cannot find is a
// WARN.
func (ac *AnalysisCollector) compareOwnPackageNames(ctx context.Context, repoID int64, read *cloneRead) {
	// The comparison is measure only, and runs inside an analysis whose
	// phases have all written: a panic here must not be the analysis's, or
	// the collection job's, which would end without its later phases
	// (0.30.5, review round 1). It hands nothing back, so the recover only
	// logs: one ERROR with the repository, the panic and one stack.
	// (The label is written out here: the list of reviewed recover sites,
	// scripts, safegoRecoverReviewed, is keyed by it.)
	defer safego.Recover(ac.logger.With("repo_id", repoID), "own-names-comparison")
	if ctx.Err() != nil {
		return // a shutdown: nothing is read and nothing is said
	}
	names, err := read.ownNames()
	if err != nil {
		if errors.Is(err, context.Canceled) {
			return
		}
		attrs := []any{"repo_id", repoID, "error", err}
		var child *errManifestChild
		if errors.As(err, &child) {
			attrs = append(attrs, "result", child.Attempt)
		}
		ac.logger.Log(ctx, manifestFailureLevel(err, slog.LevelWarn), ownNamesNotReadMessage, append(attrs, read.limits.logLimits()...)...)
		return
	}
	var store workerManifestRows = ac.store
	if ac.workerManifests != nil {
		store = ac.workerManifests
	}
	worker, err := store.GetRepoDistributionManifests(ctx, repoID)
	if err == nil && worker == nil {
		err = errors.New("the store gave no answer")
	}
	if err != nil {
		if !errors.Is(err, context.Canceled) && ctx.Err() == nil {
			ac.logger.Warn(ownNamesWorkerReadMessage, "repo_id", repoID, "error", err)
		}
		return
	}
	counts := compareOwnNames(names, worker.Rows)
	var cpu int64
	if read.run != nil {
		cpu = read.run.ownNamesCPU.Milliseconds()
	}
	ac.logger.Info(ownNamesLineMessage, counts.attrs(repoID, worker, names, cpu)...)
}

// ownNamesCounts is the comparison of one repository. Every field is a
// count of manifests (files), never of distinct names.
type ownNamesCounts struct {
	// The worker's side: its rows for the repository, and those with a
	// declared name.
	workerRows, workerNamed int
	// The analysis's side: every name-bearing manifest the walk reached,
	// and those whose reader gave a name the store holds as it is.
	manifests, named int

	// agree: a worker row with a name and the analysis's name for the same
	// path are the same stored text. differ: they are not.
	agree, differ int

	// The worker has a NAMED row and the analysis has no name for its
	// path, by why:
	//   - notInClone: the walk, which looked at every entry of the clone
	//     it met, met no regular file at that path (the file is gone or
	//     renamed since the worker's scan, or is a symbolic link now);
	//   - skippedDirectory: the path lies under a directory no walk enters
	//     (skippedManifestDir);
	//   - tooLargeOrUnreadable: the file is there and was not read;
	//   - noNameRead: the file was read and gave no name the store holds
	//     (no name, a name that cannot be stored, a type with no reader);
	//   - notCompared: whether the analysis has it is not known: the path
	//     is deeper than the reading lists, the list was cut (notListed,
	//     pathsNotStorable), or the walk could not look at an entry of the
	//     clone (walkErrors), under which the file may lie.
	workerOnlyNotInClone, workerOnlySkippedDirectory, workerOnlyTooLargeOrUnreadable, workerOnlyNoNameRead, workerOnlyNotCompared int

	// The analysis has a name and the worker has none for the path:
	//   - rootOrFirstLevel: at the root or one directory down, in a
	//     repository the worker holds rows for. That is the DEPTH the worker
	//     lists to, not what it reached: it lists only so many of the root's
	//     directories and so many entries of each
	//     (github.ManifestListingMaxDirectories, ManifestListingMaxEntries),
	//     and the line carries the clone's own two counts beside those
	//     limits. workerRowUnnamed of them are paths the worker HAS a row
	//     for, with no name (a file the forge gave no content for, a name
	//     its scan did not read); the rest are paths it has no row for (a
	//     directory beyond its limit, a file added since its scan);
	//   - deeper: two directories down or more, where the worker does not
	//     list, in a repository the worker holds rows for;
	//   - noWorkerRows: every named manifest of a repository the worker
	//     holds no row for at all. WHY it holds none this count does not
	//     say, and neither does the line: the worker stamps a repository of
	//     a forge it does not list exactly as one it listed and found
	//     nothing in.
	analysisOnlyRootOrFirstLevel, analysisOnlyWorkerRowUnnamed, analysisOnlyDeeper, analysisOnlyNoWorkerRows int
	// analysisNotCompared: named manifests at the root or one directory
	// down that were not listed, so could not be matched with a row.
	analysisNotCompared int
	// neitherNamed: worker rows with no name whose path the analysis has no
	// name for either. workerUnnamedNotCompared: worker rows with no name
	// for which the analysis's side is not known (as notCompared above, for
	// a row with a name).
	neitherNamed, workerUnnamedNotCompared int

	// The named manifests by the kind of evidence (ownEvidence*).
	evidenceRoot, evidenceMavenModule, evidenceMavenModuleNotWhole, evidenceStandalone, evidenceMavenNotMeasured int

	// Every manifest that is not named, by what became of it.
	noReader, noName, nameNotStorable, tooLarge, unreadable int

	// deeperByType are the named manifests deeper than the worker lists, by
	// manifest type: "maven=12,npm=3", in the order of the types.
	deeperByType string
}

// compareOwnNames counts. read is the analysis's reading, checked
// (checkOwnNames); worker are the distribution worker's rows for the same
// repository.
//
// The two sides are matched by path, exactly, and two names are the same
// when the store would hold the same text for both (db.StoredDeclaredName;
// the reading sends that text's digest). The counts reconcile, and the
// tests hold them to it:
//
//	workerNamed = agree + differ + the five workerOnly counts
//	workerRows  = workerNamed + analysisOnlyWorkerRowUnnamed + neitherNamed
//	              + workerUnnamedNotCompared
//	named       = analysisOnlyNoWorkerRows                              (no worker row at all)
//	named       = agree + differ + analysisOnlyRootOrFirstLevel
//	              + analysisOnlyDeeper + analysisNotCompared            (otherwise)
//	named       = the five evidence counts
//	manifests   = named + the five counts of manifests without a name
func compareOwnNames(read *ownNamesRead, worker []db.ManifestRow) ownNamesCounts {
	var c ownNamesCounts
	namedRootOrFirst, namedDeep := 0, 0
	deepByType := map[string]int{}
	for _, line := range read.tally {
		c.manifests += line.N
		switch line.State {
		case ownNameNamed:
			c.named += line.N
			if line.Reach == ownReachDeep {
				namedDeep += line.N
				deepByType[line.Type] += line.N
			} else {
				namedRootOrFirst += line.N
			}
			switch line.Evidence {
			case ownEvidenceRoot:
				c.evidenceRoot += line.N
			case ownEvidenceMavenModule:
				c.evidenceMavenModule += line.N
			case ownEvidenceMavenModuleNotWhole:
				c.evidenceMavenModuleNotWhole += line.N
			case ownEvidenceMavenNotMeasured:
				c.evidenceMavenNotMeasured += line.N
			default:
				c.evidenceStandalone += line.N
			}
		case ownNameNoReader:
			c.noReader += line.N
		case ownNameNoName:
			c.noName += line.N
		case ownNameNotStorable:
			c.nameNotStorable += line.N
		case ownNameTooLarge:
			c.tooLarge += line.N
		default:
			c.unreadable += line.N
		}
	}
	var parts []string
	for _, typ := range manifest.DeclaredNameManifestTypes() {
		if n := deepByType[typ]; n > 0 {
			parts = append(parts, fmt.Sprintf("%s=%d", typ, n))
		}
	}
	c.deeperByType = strings.Join(parts, ",")

	listedNamed := 0
	for _, l := range read.listed {
		if l.State == ownNameNamed {
			listedNamed++
		}
	}
	// A path the reading did not list is "not in the clone" only when the
	// list is whole: with manifests left out of it, a row's file may be one
	// of them; and with an entry the walk could not look at, the file may
	// lie under it.
	listWhole := read.notListed == 0 && read.pathsNotStorable == 0 && read.walkErrors == 0
	matched := 0 // listed named manifests that a worker row's path names
	// Each row is another path: the table holds a path once for a
	// repository (its unique key on the repository and the path).
	c.workerRows = len(worker)
	for _, row := range worker {
		stored, _ := db.StoredDeclaredName(row.PackageNameDeclared)
		l, listed := read.listed[row.ManifestPath]
		if listed && l.State == ownNameNamed {
			matched++
		}
		if stored == "" {
			switch {
			case listed && l.State == ownNameNamed:
				c.analysisOnlyWorkerRowUnnamed++
			case listed || underSkippedDirectory(row.ManifestPath):
				// The analysis looked, or by its rule reads no name there.
				c.neitherNamed++
			case strings.Count(row.ManifestPath, "/") > 1 || !listWhole:
				// As for a row with a name, below: the file may be one the
				// list left out or one the walk could not look at, with a
				// name or without.
				c.workerUnnamedNotCompared++
			default:
				c.neitherNamed++
			}
			continue
		}
		c.workerNamed++
		switch {
		case listed && l.State == ownNameNamed && l.Digest == ownNameDigest(stored):
			c.agree++
		case listed && l.State == ownNameNamed:
			c.differ++
		case listed && (l.State == ownNameTooLarge || l.State == ownNameUnreadable):
			c.workerOnlyTooLargeOrUnreadable++
		case listed:
			c.workerOnlyNoNameRead++
		case underSkippedDirectory(row.ManifestPath):
			c.workerOnlySkippedDirectory++
		case strings.Count(row.ManifestPath, "/") > 1 || !listWhole:
			c.workerOnlyNotCompared++
		default:
			c.workerOnlyNotInClone++
		}
	}
	if c.workerRows == 0 {
		c.analysisOnlyNoWorkerRows = c.named
		return c
	}
	c.analysisOnlyRootOrFirstLevel = listedNamed - matched + c.analysisOnlyWorkerRowUnnamed
	c.analysisOnlyDeeper = namedDeep
	c.analysisNotCompared = namedRootOrFirst - listedNamed
	return c
}

// underSkippedDirectory reports whether a manifest path lies under a
// directory the walks over a clone do not enter (skippedManifestDir, the
// declarations' rule, which the reading of the names uses).
func underSkippedDirectory(manifestPath string) bool {
	dirs := strings.Split(manifestPath, "/")
	for _, dir := range dirs[:len(dirs)-1] {
		if skippedManifestDir(dir, false) {
			return true
		}
	}
	return false
}

// attrs are the line's attributes. No declared name is among them: the
// analysis never holds one (own_names_read.go). The one text that comes
// from the repository is the example path, sanitized.
//
// Of the worker, the line gives what is STORED and makes no claim about
// what it means (db.RepoDistributionManifests says who writes each): whether
// a last-run time is recorded, the stored count of failed attempts, and the
// rows. It does not say whether the worker lists the repository's forge at
// all: that is the scanner's own test of the repository's URL
// (distribution.CompositeScanner.Scan), which this package cannot call
// without importing the worker's package, and a second spelling of it here
// would be a second owner (SR-17). A reader starts from platform.
func (c ownNamesCounts) attrs(repoID int64, worker *db.RepoDistributionManifests, read *ownNamesRead, readCPUMillis int64) []any {
	return []any{
		"repo_id", repoID,
		"platform", model.Platform(worker.PlatformID).String(),
		// repos.distribution_last_run is not NULL, and
		// repos.distribution_failed_attempts: the stored values, no more.
		"worker_last_run_recorded", worker.LastRunRecorded,
		"worker_failed_attempts", worker.FailedAttempts,
		"worker_rows", c.workerRows,
		"worker_named", c.workerNamed,
		"manifests", c.manifests,
		"named", c.named,
		"agree", c.agree,
		"differ", c.differ,
		"worker_only_not_in_clone", c.workerOnlyNotInClone,
		"worker_only_skipped_directory", c.workerOnlySkippedDirectory,
		"worker_only_too_large_or_unreadable", c.workerOnlyTooLargeOrUnreadable,
		"worker_only_no_name_read", c.workerOnlyNoNameRead,
		"worker_only_not_compared", c.workerOnlyNotCompared,
		"analysis_only_root_or_first_level", c.analysisOnlyRootOrFirstLevel,
		"analysis_only_worker_row_unnamed", c.analysisOnlyWorkerRowUnnamed,
		"analysis_only_deeper", c.analysisOnlyDeeper,
		"analysis_only_no_worker_rows", c.analysisOnlyNoWorkerRows,
		"analysis_named_not_compared", c.analysisNotCompared,
		"neither_named", c.neitherNamed,
		"worker_unnamed_not_compared", c.workerUnnamedNotCompared,
		// The clone's first directories, beside the two limits of the
		// worker's listing (the limits are the listing's own constants):
		// a clone past either holds manifests at the root's depth that the
		// worker cannot have listed, and analysis_only_root_or_first_level
		// counts them. The listing is the GitHub client's, the one forge
		// the worker lists: for a repository of another forge the two
		// booleans hold its clone against limits no listing applied to it.
		"first_level_directories", read.firstLevelDirs,
		"first_level_directories_over_worker_limit", read.firstLevelDirs > github.ManifestListingMaxDirectories,
		"first_level_directory_entries_max", read.firstLevelEntriesMax,
		"first_level_entries_over_worker_limit", read.firstLevelEntriesMax > github.ManifestListingMaxEntries,
		"evidence_root", c.evidenceRoot,
		"evidence_maven_module", c.evidenceMavenModule,
		"evidence_maven_module_tree_not_whole", c.evidenceMavenModuleNotWhole,
		"evidence_standalone", c.evidenceStandalone,
		"evidence_maven_not_measured", c.evidenceMavenNotMeasured,
		// "A module of a build" is measured for Maven only: no other reader
		// hands out the members of a build, and a workspace member of
		// another ecosystem is counted as a root or a standalone manifest.
		// And from the clone's files alone: the reading asks no repository,
		// so a build whose parent or BOM is outside the clone is not read
		// whole by it (evidence_maven_module_tree_not_whole).
		"module_of_a_build_measured_for", ownNamesModuleMeasure,
		"maven_trees", read.modules,
		// NOT the coverage record's maven_trees_not_whole, whose population
		// is another (trees with managed entries, of any size, as the
		// analysis's own reading with its repositories settled them): these
		// are the builds, trees of two or more poms, as the reading settled
		// them from the clone alone.
		"maven_builds_read_whole", read.mavenTrees,
		"maven_builds_not_read_whole", read.mavenTreesNotWhole,
		"no_name_reader", c.noReader,
		"no_name_read", c.noName,
		"name_not_storable", c.nameNotStorable,
		"too_large", c.tooLarge,
		"unreadable", c.unreadable,
		"symlinks_skipped", read.symlinks,
		"directories_skipped", read.skippedDirs,
		"entries_unreadable", read.walkErrors,
		"not_listed", read.notListed,
		"paths_not_storable", read.pathsNotStorable,
		"deeper_by_type", c.deeperByType,
		"deeper_example", textclean.Sanitize(read.deepExample),
		"read_cpu_ms", readCPUMillis,
	}
}
