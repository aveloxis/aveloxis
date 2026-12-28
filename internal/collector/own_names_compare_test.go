// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand"
	"net"
	"reflect"
	"sort"
	"strings"
	"syscall"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/manifest"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform/github"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The comparison of declared package names with the distribution worker's
// rows (0.30.5): the counts, the one line, and the two ways there is none.

// ownNameFixture is one manifest of a reading built for a test: its path,
// what became of it, the evidence it is, and its declared name.
type ownNameFixture struct {
	path, state, evidence, name string
	// hidden: within reach and not listed (the list was cut).
	hidden bool
}

// readingOf builds a checked reading from fixtures: the tally is every one
// of them, and those at the root or one directory down are listed unless
// hidden says otherwise.
func readingOf(t *testing.T, modules string, trees int, fixtures ...ownNameFixture) *ownNamesRead {
	t.Helper()
	w := &manifestWireOwnNames{Modules: modules, MavenTrees: trees}
	tally := map[ownTallyKey]int{}
	for _, f := range fixtures {
		base := f.path[strings.LastIndex(f.path, "/")+1:]
		typ := manifest.DeclaredNameManifestType(base)
		if typ == "" {
			t.Fatalf("%s is no manifest", f.path)
		}
		reach := ownReachDeep
		switch strings.Count(f.path, "/") {
		case 0:
			reach = ownReachRoot
		case 1:
			reach = ownReachFirst
		}
		tally[ownTallyKey{typ, reach, f.state, f.evidence}]++
		if reach == ownReachDeep {
			if w.DeepExample == "" && f.state == ownNameNamed {
				w.DeepExample = f.path
			}
			continue
		}
		if f.hidden {
			w.NotListed++
			continue
		}
		l := manifestWireOwnName{Path: f.path, State: f.state, Evidence: f.evidence}
		if f.state == ownNameNamed {
			l.Digest = ownNameDigest(f.name)
		}
		w.Listed = append(w.Listed, l)
	}
	for k, n := range tally {
		w.Tally = append(w.Tally, manifestWireOwnTally{Type: k.typ, Reach: k.reach, State: k.state, Evidence: k.evidence, N: n})
		if k.evidence == ownEvidenceMavenModuleNotWhole {
			w.MavenTreesNotWhole = 1 // a pom of a tree not read whole: there is such a tree
		}
	}
	read, err := checkOwnNames(w)
	if err != nil {
		t.Fatalf("the fixture is not a reading the child sends: %v", err)
	}
	return read
}

func workerRow(path, name string) db.ManifestRow {
	return db.ManifestRow{ManifestPath: path, ManifestType: manifest.DeclaredNameManifestType(path[strings.LastIndex(path, "/")+1:]), PackageNameDeclared: name}
}

// reconciles holds a comparison to the sums its comment states.
func reconciles(t *testing.T, what string, c ownNamesCounts) {
	t.Helper()
	workerOnly := c.workerOnlyNotInClone + c.workerOnlySkippedDirectory + c.workerOnlyTooLargeOrUnreadable + c.workerOnlyNoNameRead + c.workerOnlyNotCompared
	if c.workerNamed != c.agree+c.differ+workerOnly {
		t.Errorf("%s: %d worker rows with a name, and agree %d + differ %d + worker only %d", what, c.workerNamed, c.agree, c.differ, workerOnly)
	}
	if c.workerRows != c.workerNamed+c.analysisOnlyWorkerRowUnnamed+c.neitherNamed+c.workerUnnamedNotCompared {
		t.Errorf("%s: %d worker rows, and named %d + unnamed where the analysis has a name %d + neither named %d + unnamed and not compared %d", what, c.workerRows, c.workerNamed, c.analysisOnlyWorkerRowUnnamed, c.neitherNamed, c.workerUnnamedNotCompared)
	}
	if c.workerRows == 0 {
		if c.analysisOnlyNoWorkerRows != c.named || c.agree+c.differ+c.analysisOnlyRootOrFirstLevel+c.analysisOnlyDeeper+c.analysisNotCompared != 0 {
			t.Errorf("%s: with no worker row every named manifest (%d) is analysis-only for that reason, and it is %+v", what, c.named, c)
		}
	} else if c.named != c.agree+c.differ+c.analysisOnlyRootOrFirstLevel+c.analysisOnlyDeeper+c.analysisNotCompared || c.analysisOnlyNoWorkerRows != 0 {
		t.Errorf("%s: %d named, and agree %d + differ %d + within reach %d + deeper %d + not compared %d (no worker rows: %d)", what, c.named, c.agree, c.differ,
			c.analysisOnlyRootOrFirstLevel, c.analysisOnlyDeeper, c.analysisNotCompared, c.analysisOnlyNoWorkerRows)
	}
	if c.named != c.evidenceRoot+c.evidenceMavenModule+c.evidenceMavenModuleNotWhole+c.evidenceStandalone+c.evidenceMavenNotMeasured {
		t.Errorf("%s: %d named, and the evidence counts are %d, %d, %d, %d, %d", what, c.named, c.evidenceRoot, c.evidenceMavenModule, c.evidenceMavenModuleNotWhole, c.evidenceStandalone, c.evidenceMavenNotMeasured)
	}
	if c.manifests != c.named+c.noReader+c.noName+c.nameNotStorable+c.tooLarge+c.unreadable {
		t.Errorf("%s: %d manifests, and named %d and the five kinds without a name %d, %d, %d, %d, %d", what, c.manifests, c.named, c.noReader, c.noName, c.nameNotStorable, c.tooLarge, c.unreadable)
	}
	if c.analysisOnlyWorkerRowUnnamed > c.analysisOnlyRootOrFirstLevel {
		t.Errorf("%s: %d within reach, %d of them on an unnamed worker row", what, c.analysisOnlyRootOrFirstLevel, c.analysisOnlyWorkerRowUnnamed)
	}
	for name, n := range map[string]int{"agree": c.agree, "differ": c.differ, "within reach": c.analysisOnlyRootOrFirstLevel, "deeper": c.analysisOnlyDeeper,
		"not compared": c.analysisNotCompared, "neither": c.neitherNamed, "worker not compared": c.workerOnlyNotCompared, "not in clone": c.workerOnlyNotInClone,
		"unnamed not compared": c.workerUnnamedNotCompared} {
		if n < 0 {
			t.Errorf("%s: the count %q is %d", what, name, n)
		}
	}
}

// Each kind of difference lands in its count: rows that agree, differ,
// exist only on the worker's side for each reason, exist only on the
// analysis's side within the worker's reach and deeper, and no rows at all.
func TestEachDifferenceLandsInItsCount(t *testing.T) {
	read := readingOf(t, ownModulesMeasured, 1,
		ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "root"},
		ownNameFixture{path: "web/package.json", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "web-now"},
		ownNameFixture{path: "web/Cargo.toml", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "crate"},
		ownNameFixture{path: "new/package.json", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "new"},
		ownNameFixture{path: "big/package.json", state: ownNameTooLarge, evidence: ownEvidenceStandalone},
		ownNameFixture{path: "locked/package.json", state: ownNameUnreadable, evidence: ownEvidenceStandalone},
		ownNameFixture{path: "blank/package.json", state: ownNameNoName, evidence: ownEvidenceStandalone},
		ownNameFixture{path: "odd/package.json", state: ownNameNotStorable, evidence: ownEvidenceStandalone},
		ownNameFixture{path: "build.gradle", state: ownNameNoReader, evidence: ownEvidenceRoot},
		ownNameFixture{path: "svc/pom.xml", state: ownNameNamed, evidence: ownEvidenceMavenModule, name: "t:svc"},
		ownNameFixture{path: "svc/api/pom.xml", state: ownNameNamed, evidence: ownEvidenceMavenModule, name: "t:api"},
		ownNameFixture{path: "a/b/package.json", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "deep"},
		ownNameFixture{path: "a/b/c/package.json", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "deeper"},
		ownNameFixture{path: "a/b/mix.exs", state: ownNameNoReader, evidence: ownEvidenceStandalone},
	)
	worker := []db.ManifestRow{
		workerRow("package.json", "root"),             // agree
		workerRow("web/package.json", "web-then"),     // differ
		workerRow("web/Cargo.toml", ""),               // the worker has the row and no name: analysis only, within reach
		workerRow("svc/pom.xml", "t:svc"),             // agree
		workerRow("big/package.json", "big"),          // worker only: too large
		workerRow("locked/package.json", "locked"),    // worker only: unreadable
		workerRow("blank/package.json", "blank"),      // worker only: no name read
		workerRow("odd/package.json", "odd"),          // worker only: no name read (the name cannot be stored)
		workerRow("build.gradle", "from-an-old-scan"), // worker only: no name read (no reader)
		workerRow("gone/package.json", "gone"),        // worker only: not in the clone
		workerRow("vendor/package.json", "vendored"),  // worker only: under a directory no walk enters
		workerRow("node_modules/go.mod", "example/m"), // the same
		workerRow("a/b/package.json", "deep"),         // a row deeper than the worker lists: not compared
		workerRow("Gemfile", ""),                      // neither side has a name, and the file is gone
		workerRow("composer.json", "a\x00b"),          // a stored name the rule holds as none: neither named
	}
	got := compareOwnNames(read, worker)
	want := ownNamesCounts{
		workerRows: 15, workerNamed: 12, manifests: 14, named: 8,
		agree: 2, differ: 1,
		workerOnlyNotInClone: 1, workerOnlySkippedDirectory: 2, workerOnlyTooLargeOrUnreadable: 2, workerOnlyNoNameRead: 3, workerOnlyNotCompared: 1,
		analysisOnlyRootOrFirstLevel: 2, analysisOnlyWorkerRowUnnamed: 1, analysisOnlyDeeper: 3, neitherNamed: 2,
		evidenceRoot: 1, evidenceMavenModule: 2, evidenceStandalone: 5,
		noReader: 2, noName: 1, nameNotStorable: 1, tooLarge: 1, unreadable: 1,
		deeperByType: "maven=1,npm=2",
	}
	if got != want {
		t.Errorf("the comparison:\n got %+v\nwant %+v", got, want)
	}
	reconciles(t, "the fixture", got)

	// No worker row at all: every named manifest is analysis-only for that
	// one reason, whatever its depth, and nothing else is counted of them.
	none := compareOwnNames(read, nil)
	if none.analysisOnlyNoWorkerRows != 8 || none.workerRows != 0 || none.agree+none.differ+none.analysisOnlyRootOrFirstLevel+none.analysisOnlyDeeper != 0 || none.evidenceMavenModule != 2 || none.deeperByType != "maven=1,npm=2" {
		t.Errorf("with no worker row: %+v", none)
	}
	reconciles(t, "no worker rows", none)

	// Worker rows and a clone with no manifest: every named row is "not in
	// the clone", and nothing is analysis-only.
	empty := compareOwnNames(readingOf(t, ownModulesNotSettled, 0), []db.ManifestRow{workerRow("package.json", "x"), workerRow("docs/package.json", "")})
	if empty.workerOnlyNotInClone != 1 || empty.neitherNamed != 1 || empty.manifests != 0 || empty.analysisOnlyNoWorkerRows != 0 {
		t.Errorf("a clone with no manifest: %+v", empty)
	}
	reconciles(t, "a clone with no manifest", empty)

	// Two names are compared as the STORED text: exactly, case and all.
	exact := compareOwnNames(readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "Widget"}),
		[]db.ManifestRow{workerRow("package.json", "widget")})
	if exact.differ != 1 || exact.agree != 0 {
		t.Errorf("names that differ in case: agree %d, differ %d; want them to differ (the stored text is compared)", exact.agree, exact.differ)
	}
	// A path is matched exactly too: a row at another spelling is another file.
	other := compareOwnNames(readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "Web/package.json", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "w"}),
		[]db.ManifestRow{workerRow("web/package.json", "w")})
	if other.agree != 0 || other.workerOnlyNotInClone != 1 || other.analysisOnlyRootOrFirstLevel != 1 {
		t.Errorf("paths that differ in case: %+v", other)
	}
}

// The evidence a pom's name is, when the Maven trees are not known: counted
// as not measured, and the line's count of modules stays at nothing.
func TestTheEvidenceCountsSayWhenMavenWasNotMeasured(t *testing.T) {
	read := readingOf(t, ownModulesOver, 0,
		ownNameFixture{path: "pom.xml", state: ownNameNamed, evidence: ownEvidenceRoot, name: "g:root"},
		ownNameFixture{path: "m/pom.xml", state: ownNameNamed, evidence: ownEvidenceMavenNotMeasured, name: "g:m"},
		ownNameFixture{path: "m/n/pom.xml", state: ownNameNamed, evidence: ownEvidenceMavenNotMeasured, name: "g:n"},
		ownNameFixture{path: "m/build.gradle", state: ownNameNoReader, evidence: ownEvidenceStandalone},
	)
	c := compareOwnNames(read, nil)
	if c.evidenceRoot != 1 || c.evidenceMavenNotMeasured != 2 || c.evidenceMavenModule != 0 || c.evidenceMavenModuleNotWhole != 0 || c.evidenceStandalone != 0 {
		t.Errorf("the evidence counts: %+v", c)
	}
	reconciles(t, "maven not measured", c)

	// Measured: a module of a build read whole, a pom of a build that was
	// not (which is never counted with the modules, nor as standalone), and
	// a pom on its own, each in its count.
	read = readingOf(t, ownModulesMeasured, 1,
		ownNameFixture{path: "lib/pom.xml", state: ownNameNamed, evidence: ownEvidenceMavenModule, name: "l:lib"},
		ownNameFixture{path: "svc/pom.xml", state: ownNameNamed, evidence: ownEvidenceMavenModuleNotWhole, name: "t:svc"},
		ownNameFixture{path: "svc/api/pom.xml", state: ownNameNamed, evidence: ownEvidenceMavenModuleNotWhole, name: "t:api"},
		ownNameFixture{path: "svc/gone/pom.xml", state: ownNameNoName, evidence: ownEvidenceMavenModuleNotWhole},
		ownNameFixture{path: "docs/one/pom.xml", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "d:one"},
	)
	c = compareOwnNames(read, nil)
	if c.evidenceMavenModule != 1 || c.evidenceMavenModuleNotWhole != 2 || c.evidenceStandalone != 1 || c.evidenceMavenNotMeasured != 0 || c.named != 4 {
		t.Errorf("the evidence counts of a measured reading: %+v", c)
	}
	reconciles(t, "maven measured, one build not whole", c)
	// And on the line: the trees of each kind, and the poms of each.
	var log bytes.Buffer
	ac := ownNamesCollector(&log, &fakeWorkerRows{got: &db.RepoDistributionManifests{PlatformID: 1}})
	ac.compareOwnPackageNames(context.Background(), 6, &cloneRead{run: &manifestRun{ownNames: read}})
	line := jsonLines(t, &log)[0]
	for k, want := range map[string]any{"maven_trees": ownModulesMeasured, "maven_builds_read_whole": 1.0, "maven_builds_not_read_whole": 1.0,
		"evidence_maven_module": 1.0, "evidence_maven_module_tree_not_whole": 2.0, "evidence_standalone": 1.0, "evidence_maven_not_measured": 0.0} {
		if line[k] != want {
			t.Errorf("the line's %s = %v, want %v", k, line[k], want)
		}
	}
}

// A worker's row for a file the reading did not list is "not in the clone"
// only when the reading can know: with an entry of the clone that the walk
// could not look at, the file may lie under it, and the row is not compared.
func TestARowIsNotCalledGoneWhenTheWalkCouldNotLook(t *testing.T) {
	read := readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "root"})
	rows := []db.ManifestRow{workerRow("package.json", "root"), workerRow("locked/package.json", "inside")}
	c := compareOwnNames(read, rows)
	if c.workerOnlyNotInClone != 1 || c.workerOnlyNotCompared != 0 {
		t.Fatalf("premise: with every entry looked at, the row of a file that is not there is 'not in the clone': %+v", c)
	}
	read.walkErrors = 1
	c = compareOwnNames(read, rows)
	if c.workerOnlyNotInClone != 0 || c.workerOnlyNotCompared != 1 || c.agree != 1 {
		t.Errorf("with an entry the walk could not look at: not in the clone %d, not compared %d, agree %d; want 0, 1 and 1", c.workerOnlyNotInClone, c.workerOnlyNotCompared, c.agree)
	}
	reconciles(t, "an entry the walk could not look at", c)
}

// Which reason a row has when two could be given: a row under a directory no
// walk enters is told as that, whatever else is not known (the list cut, an
// entry not looked at), because that reason is certain and the other is "not
// known".
func TestARowUnderASkippedDirectoryIsToldAsThatWhateverElseIsUnknown(t *testing.T) {
	rows := []db.ManifestRow{workerRow("vendor/package.json", "vendored"), workerRow("node_modules/go.mod", "example/m"), workerRow("other/package.json", "other")}
	for name, unknown := range map[string]func(*ownNamesRead){
		"the list was cut":                 func(r *ownNamesRead) { r.notListed = 3 },
		"a path could not be stored":       func(r *ownNamesRead) { r.pathsNotStorable = 1 },
		"an entry could not be looked at":  func(r *ownNamesRead) { r.walkErrors = 2 },
		"nothing is unknown (the premise)": func(*ownNamesRead) {},
	} {
		read := readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "root"})
		unknown(read)
		c := compareOwnNames(read, rows)
		whole := read.notListed+read.pathsNotStorable+read.walkErrors == 0
		wantGone, wantNotCompared := 0, 1
		if whole {
			wantGone, wantNotCompared = 1, 0
		}
		if c.workerOnlySkippedDirectory != 2 || c.workerOnlyNotInClone != wantGone || c.workerOnlyNotCompared != wantNotCompared {
			t.Errorf("%s: skipped directory %d, not in the clone %d, not compared %d; want 2, %d, %d", name, c.workerOnlySkippedDirectory, c.workerOnlyNotInClone, c.workerOnlyNotCompared, wantGone, wantNotCompared)
		}
	}
}

// A worker row with NO name is "neither side has a name" only where the
// analysis's side is known: it listed the path, or the path is under a
// directory it reads no name in, or the list is whole and the path is not
// in it. Where the list is not whole (cut, a path not storable, an entry not
// looked at), or the path is deeper than the list, the file may be one the
// analysis named, and the row is counted as not compared, as a row with a
// name is (review round 2: such rows were all "neither named").
func TestAnUnnamedRowIsNotComparedWhereTheAnalysisSideIsNotKnown(t *testing.T) {
	rows := []db.ManifestRow{
		workerRow("package.json", ""),           // listed, named by the analysis
		workerRow("quiet/package.json", ""),     // listed, no name read
		workerRow("vendor/package.json", ""),    // under a directory no walk enters
		workerRow("other/package.json", ""),     // not listed
		workerRow("a/b/c/package.json", ""),     // deeper than the list
		workerRow("named/package.json", "n"),    // a row with a name, not listed
		workerRow("web/package.json", "web"),    // a row with a name, listed and equal
		workerRow("vendor/x/composer.json", ""), // deeper AND under a skipped directory
	}
	for name, unknown := range map[string]func(*ownNamesRead){
		"the list was cut":                 func(r *ownNamesRead) { r.notListed = 3 },
		"a path could not be stored":       func(r *ownNamesRead) { r.pathsNotStorable = 1 },
		"an entry could not be looked at":  func(r *ownNamesRead) { r.walkErrors = 2 },
		"nothing is unknown (the premise)": func(*ownNamesRead) {},
	} {
		read := readingOf(t, ownModulesNotSettled, 0,
			ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "root"},
			ownNameFixture{path: "quiet/package.json", state: ownNameNoName, evidence: ownEvidenceStandalone},
			ownNameFixture{path: "web/package.json", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "web"})
		unknown(read)
		c := compareOwnNames(read, rows)
		whole := read.notListed+read.pathsNotStorable+read.walkErrors == 0
		// Certain either way: the listed one the analysis named (1), the
		// listed one with no name and the two under vendor (3 neither), the
		// deeper one (1 not compared). "other" moves with the list.
		wantNeither, wantNotCompared := 3, 2
		if whole {
			wantNeither, wantNotCompared = 4, 1
		}
		if c.analysisOnlyWorkerRowUnnamed != 1 || c.neitherNamed != wantNeither || c.workerUnnamedNotCompared != wantNotCompared || c.agree != 1 {
			t.Errorf("%s: the analysis alone has a name %d, neither named %d, unnamed and not compared %d, agree %d; want 1, %d, %d, 1",
				name, c.analysisOnlyWorkerRowUnnamed, c.neitherNamed, c.workerUnnamedNotCompared, c.agree, wantNeither, wantNotCompared)
		}
		if c.workerRows != len(rows) || c.workerNamed != 2 {
			t.Errorf("%s: %d rows, %d named; want %d and 2", name, c.workerRows, c.workerNamed, len(rows))
		}
		reconciles(t, name, c)
	}
	// And on the line.
	read := readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "root"})
	read.walkErrors = 1
	var log bytes.Buffer
	ac := ownNamesCollector(&log, &fakeWorkerRows{got: &db.RepoDistributionManifests{PlatformID: 1, Rows: []db.ManifestRow{workerRow("other/package.json", ""), workerRow("docs/go.mod", "")}}})
	ac.compareOwnPackageNames(context.Background(), 8, &cloneRead{run: &manifestRun{ownNames: read}})
	if line := jsonLines(t, &log)[0]; line["worker_unnamed_not_compared"] != 2.0 || line["neither_named"] != 0.0 || line["worker_rows"] != 2.0 {
		t.Errorf("the line: worker_unnamed_not_compared %v, neither_named %v, worker_rows %v; want 2, 0, 2", line["worker_unnamed_not_compared"], line["neither_named"], line["worker_rows"])
	}
}

// The line carries the clone's first directories beside the worker's two
// listing limits, which are the listing's own constants: past either, the
// manifests at the root's depth include ones the worker cannot have listed.
func TestTheLineHoldsTheClonesFirstDirectoriesAgainstTheWorkersLimits(t *testing.T) {
	for _, c := range []struct {
		dirs, entries         int
		overDirs, overEntries bool
	}{
		{0, 0, false, false},
		{github.ManifestListingMaxDirectories, github.ManifestListingMaxEntries, false, false},
		{github.ManifestListingMaxDirectories + 1, github.ManifestListingMaxEntries, true, false},
		{github.ManifestListingMaxDirectories, github.ManifestListingMaxEntries + 1, false, true},
		{4000, 5000, true, true},
	} {
		read := readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "root"})
		read.firstLevelDirs, read.firstLevelEntriesMax = c.dirs, c.entries
		var log bytes.Buffer
		ac := ownNamesCollector(&log, &fakeWorkerRows{got: &db.RepoDistributionManifests{PlatformID: 1, LastRunRecorded: true}})
		ac.compareOwnPackageNames(context.Background(), 5, &cloneRead{run: &manifestRun{ownNames: read}})
		line := jsonLines(t, &log)[0]
		if line["first_level_directories"] != float64(c.dirs) || line["first_level_directories_over_worker_limit"] != c.overDirs ||
			line["first_level_directory_entries_max"] != float64(c.entries) || line["first_level_entries_over_worker_limit"] != c.overEntries {
			t.Errorf("%d directories, %d entries in the largest: the line says %v, %v, %v, %v; want over the directory limit %v and over the entry limit %v", c.dirs, c.entries,
				line["first_level_directories"], line["first_level_directories_over_worker_limit"], line["first_level_directory_entries_max"], line["first_level_entries_over_worker_limit"], c.overDirs, c.overEntries)
		}
	}
	// The limits are the worker's: what its listing really does.
	if github.ManifestListingMaxDirectories != 50 || github.ManifestListingMaxEntries != 1000 {
		t.Errorf("the worker's listing limits are %d directories and %d entries; the docs say 50 and 1,000", github.ManifestListingMaxDirectories, github.ManifestListingMaxEntries)
	}
}

// A panic in the comparison is the measurement's failure and nobody else's:
// it is recovered where the comparison is, logged once at ERROR with the
// repository, and the caller goes on.
func TestAPanicInTheComparisonIsContained(t *testing.T) {
	read := readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "n"})
	var log bytes.Buffer
	ac := &AnalysisCollector{logger: slog.New(slog.NewJSONHandler(&log, nil)), OwnPackageNamesCompare: true, workerManifests: panickingWorkerRows{}}
	returned := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("the panic left the comparison: %v", r)
			}
		}()
		ac.compareOwnPackageNames(context.Background(), 77, &cloneRead{run: &manifestRun{ownNames: read}})
		returned = true
	}()
	if !returned {
		t.Fatal("the comparison did not return")
	}
	lines := jsonLines(t, &log)
	if len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0]["name"] != "own-names-comparison" || lines[0]["repo_id"] != 77.0 ||
		!strings.Contains(fmt.Sprint(lines[0]["panic"]), "planted in the rows' read") {
		t.Errorf("logged %v; want ONE ERROR line of the recovered panic, with the comparison's name, the repository and the panic's value, and no comparison line", lines)
	}

	// The recover is the comparison's FIRST statement: nothing it does comes
	// before it. A caller that hands it no reading at all (a defect, and a
	// panic at its first use of the reading) is contained like any other.
	log.Reset()
	func() {
		defer func() {
			if r := recover(); r != nil {
				t.Errorf("a panic at the comparison's first use of its reading left it: %v", r)
			}
		}()
		ac.compareOwnPackageNames(context.Background(), 78, nil)
	}()
	if lines := jsonLines(t, &log); len(lines) != 1 || lines[0]["level"] != "ERROR" || lines[0]["name"] != "own-names-comparison" || lines[0]["repo_id"] != 78.0 {
		t.Errorf("with no reading at all: logged %v; want ONE ERROR line of the recovered panic", lines)
	}
}

// panickingWorkerRows panics where the comparison reads the worker's rows.
type panickingWorkerRows struct{}

func (panickingWorkerRows) GetRepoDistributionManifests(context.Context, int64) (*db.RepoDistributionManifests, error) {
	panic("planted in the rows' read")
}

// Over worlds made at random, the counts reconcile: no manifest and no
// worker row is counted twice or not at all, whatever the two sides hold.
func TestTheCountsReconcileOverRandomWorlds(t *testing.T) {
	rng := rand.New(rand.NewSource(20261227))
	bases := []string{"package.json", "pom.xml", "Cargo.toml", "build.gradle", "meta.yaml", "widget.gemspec", "mix.exs"}
	dirs := []string{"", "a/", "b/", "vendor/", "a/x/", "b/y/z/", "node_modules/", "c/"}
	states := []string{ownNameNamed, ownNameNamed, ownNameNamed, ownNameNoName, ownNameNotStorable, ownNameTooLarge, ownNameUnreadable}
	seenDiffer, seenCut, seenNoRows := 0, 0, 0
	const worlds = 4000
	for w := 0; w < worlds; w++ {
		modules := ownModulesStates[rng.Intn(len(ownModulesStates))]
		trees := 0
		if modules == ownModulesMeasured {
			trees = 1 + rng.Intn(3)
		}
		var fixtures []ownNameFixture
		var worker []db.ManifestRow
		used := map[string]bool{}
		for i, n := 0, rng.Intn(12); i < n; i++ {
			dir := dirs[rng.Intn(len(dirs))]
			if strings.HasPrefix(dir, "vendor/") || strings.HasPrefix(dir, "node_modules/") {
				continue // no walk enters these: the analysis has nothing there
			}
			p := dir + bases[rng.Intn(len(bases))]
			if used[p] {
				continue
			}
			used[p] = true
			base := p[strings.LastIndex(p, "/")+1:]
			f := ownNameFixture{path: p, state: states[rng.Intn(len(states))], name: fmt.Sprintf("n%d", rng.Intn(4)), hidden: rng.Intn(6) == 0}
			if !manifest.HasDeclaredNameReader(base) {
				f.state = ownNameNoReader
			}
			switch {
			case dir == "":
				f.evidence = ownEvidenceRoot
			case manifest.IsPomManifest(base) && modules != ownModulesMeasured:
				f.evidence = ownEvidenceMavenNotMeasured
			case manifest.IsPomManifest(base) && rng.Intn(3) == 0:
				f.evidence = ownEvidenceMavenModule
			case manifest.IsPomManifest(base) && rng.Intn(2) == 0:
				f.evidence = ownEvidenceMavenModuleNotWhole
			default:
				f.evidence = ownEvidenceStandalone
			}
			fixtures = append(fixtures, f)
		}
		rowPaths := map[string]bool{}
		for i, n := 0, rng.Intn(10); i < n && rng.Intn(5) != 0; i++ {
			p := dirs[rng.Intn(len(dirs))] + bases[rng.Intn(len(bases))]
			if rowPaths[p] {
				continue
			}
			rowPaths[p] = true
			name := ""
			if rng.Intn(4) != 0 {
				name = fmt.Sprintf("n%d", rng.Intn(4))
			}
			worker = append(worker, workerRow(p, name))
		}
		read := readingOf(t, modules, trees, fixtures...)
		c := compareOwnNames(read, worker)
		reconciles(t, fmt.Sprintf("world %d", w), c)
		if t.Failed() {
			t.Fatalf("world %d: fixtures %+v, worker %+v, counts %+v", w, fixtures, worker, c)
		}
		if c.differ > 0 {
			seenDiffer++
		}
		if read.notListed > 0 && c.workerOnlyNotCompared > 0 {
			seenCut++
		}
		if c.workerRows == 0 && c.named > 0 {
			seenNoRows++
		}
		// The same world, the rows in another order: the same counts.
		rng.Shuffle(len(worker), func(i, j int) { worker[i], worker[j] = worker[j], worker[i] })
		if again := compareOwnNames(read, worker); again != c {
			t.Fatalf("world %d: the counts depend on the order of the worker's rows:\n %+v\n %+v", w, c, again)
		}
	}
	// The worlds reached the shapes the invariants are about.
	if seenDiffer < worlds/100 || seenCut < worlds/100 || seenNoRows < worlds/50 {
		t.Errorf("of %d worlds, %d had names that differ, %d a cut list with a row not compared, %d no worker rows: the generator lost a shape", worlds, seenDiffer, seenCut, seenNoRows)
	}
}

// Which paths lie under a directory no walk enters: the walks' own rule.
func TestAPathUnderASkippedDirectory(t *testing.T) {
	for p, want := range map[string]bool{
		"vendor/package.json": true, "node_modules/x/package.json": true, ".git/config/pom.xml": true, "a/vendor/go.mod": true,
		"package.json": false, "vendors/package.json": false, "a/b/package.json": false, "vendor": false, "__pycache__/setup.py": false, "a/node_modules": false,
	} {
		if underSkippedDirectory(p) != want {
			t.Errorf("underSkippedDirectory(%q) = %v", p, !want)
		}
	}
	// The rule is the declarations walk's, which the reading uses.
	for _, dir := range []string{"vendor", "node_modules", ".git"} {
		if !skippedManifestDir(dir, false) {
			t.Errorf("%s is no longer a directory the walks skip: the comparison's reason is stale", dir)
		}
	}
}

// --- the line ------------------------------------------------------------

// fakeWorkerRows answers for the distribution worker's rows.
type fakeWorkerRows struct {
	got   *db.RepoDistributionManifests
	err   error
	asked []int64
}

func (f *fakeWorkerRows) GetRepoDistributionManifests(_ context.Context, repoID int64) (*db.RepoDistributionManifests, error) {
	f.asked = append(f.asked, repoID)
	return f.got, f.err
}

// jsonLines are a JSON log's records.
func jsonLines(t *testing.T, log *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for _, line := range strings.Split(strings.TrimSpace(log.String()), "\n") {
		if line == "" {
			continue
		}
		var rec map[string]any
		if err := json.Unmarshal([]byte(line), &rec); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		out = append(out, rec)
	}
	return out
}

func ownNamesCollector(log *bytes.Buffer, rows *fakeWorkerRows) *AnalysisCollector {
	return &AnalysisCollector{logger: slog.New(slog.NewJSONHandler(log, &slog.HandlerOptions{Level: slog.LevelDebug})), OwnPackageNamesCompare: true, workerManifests: rows}
}

// ownNamesLineFields are the attributes of the one line, in its order: the
// documentation lists exactly these.
var ownNamesLineFields = []string{
	"repo_id", "platform", "worker_last_run_recorded", "worker_failed_attempts", "worker_rows", "worker_named", "manifests", "named", "agree", "differ",
	"worker_only_not_in_clone", "worker_only_skipped_directory", "worker_only_too_large_or_unreadable", "worker_only_no_name_read", "worker_only_not_compared",
	"analysis_only_root_or_first_level", "analysis_only_worker_row_unnamed", "analysis_only_deeper", "analysis_only_no_worker_rows", "analysis_named_not_compared", "neither_named", "worker_unnamed_not_compared",
	"first_level_directories", "first_level_directories_over_worker_limit", "first_level_directory_entries_max", "first_level_entries_over_worker_limit",
	"evidence_root", "evidence_maven_module", "evidence_maven_module_tree_not_whole", "evidence_standalone", "evidence_maven_not_measured",
	"module_of_a_build_measured_for", "maven_trees", "maven_builds_read_whole", "maven_builds_not_read_whole",
	"no_name_reader", "no_name_read", "name_not_storable", "too_large", "unreadable",
	"symlinks_skipped", "directories_skipped", "entries_unreadable", "not_listed", "paths_not_storable",
	"deeper_by_type", "deeper_example", "read_cpu_ms",
}

// One INFO line for a repository both sides were read for: counts, the
// platform, and no declared name anywhere in it.
func TestTheComparisonIsOneInfoLineOfCounts(t *testing.T) {
	secret := "a-name-that-must-not-be-logged"
	read := readingOf(t, ownModulesMeasured, 2,
		ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: secret},
		ownNameFixture{path: "web/package.json", state: ownNameNamed, evidence: ownEvidenceStandalone, name: secret + "-web"},
		ownNameFixture{path: "svc/api/pom.xml", state: ownNameNamed, evidence: ownEvidenceMavenModule, name: "g:" + secret},
	)
	read.symlinks, read.skippedDirs, read.walkErrors = 3, 4, 5
	// Of the worker the line prints what the store handed it, as it was
	// handed: whether a last-run time is recorded, the count of failed
	// attempts, the rows. It draws no conclusion from them, so every pairing
	// is printed alike. (Which pairings the worker's own writers leave, for
	// which repositories, is the database tier's:
	// TestTheLinePrintsWhatTheWorkerStoredOfEachRepository.)
	for _, c := range []struct {
		platform model.Platform
		name     string
		lastRun  bool
		failed   int
		rows     []db.ManifestRow
		want     map[string]any
	}{
		{model.PlatformGitHub, "GitHub", true, 0, []db.ManifestRow{workerRow("package.json", secret), workerRow("web/package.json", secret+"-stored")},
			map[string]any{"agree": 1.0, "differ": 1.0, "analysis_only_deeper": 1.0, "analysis_only_no_worker_rows": 0.0, "worker_rows": 2.0, "worker_named": 2.0}},
		// No row at all: every name is analysis-only, whatever the two
		// stored values are and whichever forge it is.
		{model.PlatformGitLab, "GitLab", true, 0, nil, map[string]any{"agree": 0.0, "analysis_only_no_worker_rows": 3.0, "worker_rows": 0.0}},
		{model.PlatformGenericGit, "Git", false, 0, nil, map[string]any{"analysis_only_no_worker_rows": 3.0, "analysis_only_deeper": 0.0}},
		{model.GitLabInstanceIDMin + 4, "GitLab", false, 7, nil, map[string]any{"analysis_only_no_worker_rows": 3.0}},
		{model.PlatformGitHub, "GitHub", true, db.DistributionMaxFailures + 2, nil, map[string]any{"analysis_only_no_worker_rows": 3.0, "worker_rows": 0.0}},
		// Rows with no last-run time recorded: compared all the same.
		{model.PlatformGitHub, "GitHub", false, 3, []db.ManifestRow{workerRow("package.json", secret)},
			map[string]any{"agree": 1.0, "analysis_only_root_or_first_level": 1.0, "analysis_only_no_worker_rows": 0.0, "worker_rows": 1.0}},
	} {
		var log bytes.Buffer
		rows := &fakeWorkerRows{got: &db.RepoDistributionManifests{PlatformID: int(c.platform), LastRunRecorded: c.lastRun, FailedAttempts: c.failed, Rows: c.rows}}
		ac := ownNamesCollector(&log, rows)
		ac.compareOwnPackageNames(context.Background(), 41, &cloneRead{run: &manifestRun{ownNames: read, ownNamesCPU: 1500_000_000}})
		lines := jsonLines(t, &log)
		if len(lines) != 1 || lines[0]["msg"] != ownNamesLineMessage || lines[0]["level"] != "INFO" {
			t.Fatalf("%s: logged %v; want the one INFO line", c.name, lines)
		}
		line := lines[0]
		want := map[string]any{"repo_id": 41.0, "platform": c.name, "worker_last_run_recorded": c.lastRun, "worker_failed_attempts": float64(c.failed), "manifests": 3.0, "named": 3.0,
			"evidence_root": 1.0, "evidence_maven_module": 1.0, "evidence_maven_module_tree_not_whole": 0.0, "evidence_standalone": 1.0, "evidence_maven_not_measured": 0.0,
			"module_of_a_build_measured_for": "maven, from the clone's files alone (no repository is asked)", "maven_trees": ownModulesMeasured, "maven_builds_read_whole": 2.0, "maven_builds_not_read_whole": 0.0,
			"first_level_directories": 0.0, "first_level_directories_over_worker_limit": false,
			"symlinks_skipped": 3.0, "directories_skipped": 4.0, "entries_unreadable": 5.0, "not_listed": 0.0, "paths_not_storable": 0.0,
			"deeper_by_type": "maven=1", "deeper_example": "svc/api/pom.xml", "read_cpu_ms": 1500.0}
		for k, v := range c.want {
			want[k] = v
		}
		for k, v := range want {
			if line[k] != v {
				t.Errorf("%s: %s = %v, want %v", c.name, k, line[k], v)
			}
		}
		// Exactly the documented fields (and slog's own three).
		var got []string
		for k := range line {
			if k != "time" && k != "level" && k != "msg" {
				got = append(got, k)
			}
		}
		wantFields := append([]string(nil), ownNamesLineFields...)
		sort.Strings(got)
		sort.Strings(wantFields)
		if !reflect.DeepEqual(got, wantFields) {
			t.Errorf("%s: the line's fields are %v, want %v", c.name, got, wantFields)
		}
		if strings.Contains(log.String(), secret) {
			t.Errorf("%s: a declared name is in the log: %s", c.name, log.String())
		}
		if !reflect.DeepEqual(rows.asked, []int64{41}) {
			t.Errorf("%s: the worker's rows were asked for %v; want once, for the repository", c.name, rows.asked)
		}
	}
	// The line's order is the documented one (a text handler prints it so).
	var text bytes.Buffer
	ac := &AnalysisCollector{logger: slog.New(slog.NewTextHandler(&text, nil)), workerManifests: &fakeWorkerRows{got: &db.RepoDistributionManifests{}}}
	ac.compareOwnPackageNames(context.Background(), 1, &cloneRead{run: &manifestRun{ownNames: read}})
	at := 0
	for _, field := range ownNamesLineFields {
		i := strings.Index(text.String()[at:], " "+field+"=")
		if i < 0 {
			t.Fatalf("the field %s is not in the line, or not in its place: %s", field, text.String())
		}
		at += i + 1
	}
}

// An example path that holds what a log must not is logged cleaned.
func TestTheExamplePathIsSanitized(t *testing.T) {
	read := readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "a/b/package.json", state: ownNameNamed, evidence: ownEvidenceStandalone, name: "n"})
	// The parent refuses such a path from the child (checkOwnNames); the
	// line cleans what it prints all the same, and this holds it to that.
	read.deepExample = "a/b\x00\x1b[31m/package.json"
	var log bytes.Buffer
	ac := ownNamesCollector(&log, &fakeWorkerRows{got: &db.RepoDistributionManifests{PlatformID: 1}})
	ac.compareOwnPackageNames(context.Background(), 1, &cloneRead{run: &manifestRun{ownNames: read}})
	line := jsonLines(t, &log)[0]
	if got, _ := line["deeper_example"].(string); strings.ContainsAny(got, "\x00\x1b") || !strings.Contains(got, "package.json") {
		t.Errorf("the example path is logged as %q", got)
	}
}

// A side that could not be read is a WARN and NO line: never a line that
// counts "the worker has none" or "the clone declares none".
func TestASideThatCouldNotBeReadIsAWarnAndNoLine(t *testing.T) {
	read := readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "n"})
	limits := ManifestLimits{CPU: 7e9, HeapBytes: 64 << 20}
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
	cpu := &errManifestChild{Attempt: model.InventoryAttemptReadCPULimit, detail: "the manifest reader stopped itself while it read the declared package names"}
	for name, c := range map[string]struct {
		read    *cloneRead
		rows    *fakeWorkerRows
		msg     string
		level   string
		asked   int
		attrs   map[string]any
		without []string
	}{
		"the worker's rows could not be read": {&cloneRead{run: &manifestRun{ownNames: read}, limits: limits}, &fakeWorkerRows{err: fmt.Errorf("query manifests: %w", refused)},
			ownNamesWorkerReadMessage, "WARN", 1, map[string]any{"repo_id": 8.0}, []string{"agree"}},
		"the store answered with nothing": {&cloneRead{run: &manifestRun{ownNames: read}, limits: limits}, &fakeWorkerRows{},
			ownNamesWorkerReadMessage, "WARN", 1, nil, []string{"agree"}},
		"the names were stopped at the CPU limit": {&cloneRead{run: &manifestRun{ownNamesErr: cpu}, limits: limits}, &fakeWorkerRows{got: &db.RepoDistributionManifests{}},
			ownNamesNotReadMessage, "WARN", 0, map[string]any{"repo_id": 8.0, "result": model.InventoryAttemptReadCPULimit, "manifest_read_cpu_seconds": 7.0, "manifest_read_memory_mb": 64.0}, []string{"agree"}},
		"the child did not get as far as the names": {&cloneRead{run: &manifestRun{}, runErr: manifestChildFailed("the manifest reader failed: exit status 2"), limits: limits}, &fakeWorkerRows{got: &db.RepoDistributionManifests{}},
			ownNamesNotReadMessage, "WARN", 0, map[string]any{"result": model.InventoryAttemptReadFailed}, nil},
		"the child could not be started": {&cloneRead{runErr: manifestChildFailed("the manifest reader could not be started"), limits: limits}, &fakeWorkerRows{got: &db.RepoDistributionManifests{}},
			ownNamesNotReadMessage, "WARN", 0, nil, nil},
		"the names were not asked for": {&cloneRead{run: &manifestRun{}, limits: limits}, &fakeWorkerRows{got: &db.RepoDistributionManifests{}},
			ownNamesNotReadMessage, "WARN", 0, nil, nil},
		"the clone's root could not be read": {&cloneRead{run: &manifestRun{ownNamesErr: &errManifestRoot{errors.New("lstat: no such file or directory")}}, limits: limits}, &fakeWorkerRows{got: &db.RepoDistributionManifests{}},
			ownNamesNotReadMessage, "WARN", 0, nil, []string{"result"}},
		// A binary of another version is said once, at Error, for the whole
		// process (runManifestChild): this line is at Debug then, as the
		// phases' own are.
		"the reader is another version": {&cloneRead{run: &manifestRun{}, runErr: &errManifestChild{Attempt: model.InventoryAttemptReadFailed, Stale: true, detail: "restart serve"}, limits: limits}, &fakeWorkerRows{got: &db.RepoDistributionManifests{}},
			ownNamesNotReadMessage, "DEBUG", 0, nil, nil},
	} {
		var log bytes.Buffer
		ac := ownNamesCollector(&log, c.rows)
		ac.compareOwnPackageNames(context.Background(), 8, c.read)
		lines := jsonLines(t, &log)
		if len(lines) != 1 || lines[0]["msg"] != c.msg || lines[0]["level"] != c.level {
			t.Errorf("%s: logged %v; want one %s line %q and no other", name, lines, c.level, c.msg)
			continue
		}
		if lines[0]["error"] == nil || lines[0]["error"] == "" {
			t.Errorf("%s: the line carries no error: %v", name, lines[0])
		}
		for k, v := range c.attrs {
			if lines[0][k] != v {
				t.Errorf("%s: %s = %v, want %v", name, k, lines[0][k], v)
			}
		}
		for _, k := range c.without {
			if _, has := lines[0][k]; has {
				t.Errorf("%s: the line carries %s", name, k)
			}
		}
		if len(c.rows.asked) != c.asked {
			t.Errorf("%s: the worker's rows were asked for %d times, want %d", name, len(c.rows.asked), c.asked)
		}
	}
}

// A shutdown is silent, wherever it lands: before the comparison, as the
// reason the names were not read, and as the reason the rows were not.
func TestAShutdownDuringTheComparisonSaysNothing(t *testing.T) {
	read := readingOf(t, ownModulesNotSettled, 0, ownNameFixture{path: "package.json", state: ownNameNamed, evidence: ownEvidenceRoot, name: "n"})
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for name, c := range map[string]struct {
		ctx  context.Context
		read *cloneRead
		rows *fakeWorkerRows
	}{
		"the context is over before the comparison": {cancelled, &cloneRead{run: &manifestRun{ownNames: read}}, &fakeWorkerRows{got: &db.RepoDistributionManifests{}}},
		"the child was stopped by a shutdown":       {context.Background(), &cloneRead{runErr: context.Canceled}, &fakeWorkerRows{got: &db.RepoDistributionManifests{}}},
		"the rows' read was cancelled":              {context.Background(), &cloneRead{run: &manifestRun{ownNames: read}}, &fakeWorkerRows{err: fmt.Errorf("query manifests: %w", context.Canceled)}},
	} {
		var log bytes.Buffer
		ac := ownNamesCollector(&log, c.rows)
		ac.compareOwnPackageNames(c.ctx, 8, c.read)
		if log.Len() != 0 {
			t.Errorf("%s: logged %s; want nothing", name, log.String())
		}
	}
	// A rows read that fails as the context ends is the shutdown's too.
	ctx, stop := context.WithCancel(context.Background())
	var log bytes.Buffer
	rows := &stoppingWorkerRows{stop: stop}
	ac := &AnalysisCollector{logger: slog.New(slog.NewJSONHandler(&log, nil)), workerManifests: rows}
	ac.compareOwnPackageNames(ctx, 8, &cloneRead{run: &manifestRun{ownNames: read}})
	if log.Len() != 0 || !rows.asked {
		t.Errorf("a read that failed while the context ended: asked %v, logged %s; want it asked and nothing logged", rows.asked, log.String())
	}
}

// stoppingWorkerRows ends the context and fails as a closed connection does.
type stoppingWorkerRows struct {
	stop  func()
	asked bool
}

func (s *stoppingWorkerRows) GetRepoDistributionManifests(context.Context, int64) (*db.RepoDistributionManifests, error) {
	s.asked = true
	s.stop()
	return nil, io.ErrClosedPipe
}

// --- the key -------------------------------------------------------------

// SR-10, the wiring half: collection.own_package_names_compare from the
// file, loaded as serve loads it (the defaults, then the file), to the
// analysis collector, to the request the child is sent, and to the line the
// scheduler writes at its start. Absent and false are the default: off.
func TestTheOwnNamesKeyReachesTheCollectorTheRequestAndTheStartLine(t *testing.T) {
	for _, c := range []struct {
		name, json string
		want       bool
	}{
		{"absent: the default", ``, false},
		{"false", `"own_package_names_compare": false`, false},
		{"true", `"own_package_names_compare": true`, true},
	} {
		cfg := loadCollectionJSON(t, c.json)
		var log bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&log, nil))
		p := NewAnalysisPhases(nil, logger, &cfg.Collection, nil, nil)
		ac := p.newCollector()
		if ac.OwnPackageNamesCompare != c.want || p.OwnPackageNamesCompare != c.want {
			t.Errorf("%s: the collector has %v (the phases %v), want %v", c.name, ac.OwnPackageNamesCompare, p.OwnPackageNamesCompare, c.want)
		}
		// The effective settings a `collect --analysis` logs: the key is
		// among them only when it is on, so the line of a deployment that
		// never set it is the line it always was.
		attrs := fmt.Sprint(p.SettingsAttrs()...)
		if strings.Contains(attrs, "own_package_names_compare") != c.want {
			t.Errorf("%s: the settings logged are %v", c.name, p.SettingsAttrs())
		}
		LogOwnPackageNamesCompare(logger, &cfg.Collection)
		lines := jsonLines(t, &log)
		if len(lines) != 1 || lines[0]["msg"] != ownNamesSettingMessage || lines[0]["level"] != "INFO" || lines[0]["on"] != c.want {
			t.Errorf("%s: the start line is %v; want one INFO line with on=%v", c.name, lines, c.want)
		}
	}
	// The request an analysis sends its child carries the collector's
	// value, as it carries the two knobs beside it (the pins on readClone
	// in analysis_actions_test.go and manifest_child_test.go; what the
	// child does with it, and that a child not asked sends nothing of the
	// names, is driven through the real child in own_names_read_test.go,
	// and readClone itself against the database in own_names_db_test.go).
	request := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (ac *AnalysisCollector) readClone("))
	for name, c := range map[string]struct {
		src  string
		want bool
	}{
		"readClone":                 {request, true},
		"the collector's value":     {"req := manifestRequest{Passes: p, OwnNames: ac.OwnPackageNamesCompare}", true},
		"always asked":              {"req := manifestRequest{Passes: p, OwnNames: true}", false},
		"only in a comment":         {srctest.StripGoComments("req := manifestRequest{Passes: p} // OwnNames: ac.OwnPackageNamesCompare"), false},
		"another collector's value": {"req := manifestRequest{Passes: p, OwnNames: other.OwnPackageNamesCompare}", false},
		"not asked at all":          {"req := manifestRequest{Passes: p}", false},
	} {
		if got := strings.Contains(c.src, "OwnNames: ac.OwnPackageNamesCompare"); got != c.want {
			t.Errorf("%s: the request is built with the collector's own_package_names_compare: %v, want %v", name, got, c.want)
		}
	}
	// A scheduler with no collection config is told "off", and is not stopped.
	var log bytes.Buffer
	LogOwnPackageNamesCompare(slog.New(slog.NewJSONHandler(&log, nil)), nil)
	if lines := jsonLines(t, &log); len(lines) != 1 || lines[0]["on"] != false {
		t.Errorf("with no collection config the start line is %v; want on=false", lines)
	}
	// With the key off the settings a collect logs are the 0.30.4 list.
	off := NewAnalysisPhases(nil, slog.New(slog.NewTextHandler(io.Discard, nil)), &loadCollectionJSON(t, ``).Collection, nil, nil)
	var keys []string
	for i, a := range off.SettingsAttrs() {
		if i%2 == 0 {
			keys = append(keys, a.(string))
		}
	}
	if want := []string{"repo_clone_dir", "transitive_lockfiles", "dev_build_deps", "github_actions_deps", "vuln_scan_transitive", "keyed_github_client", "osv_cache", "retain_clone"}; !reflect.DeepEqual(keys, want) {
		t.Errorf("with the key off the settings logged are %v; 0.30.4 logged %v", keys, want)
	}
}
