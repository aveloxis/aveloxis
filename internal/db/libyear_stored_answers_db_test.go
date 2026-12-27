// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"errors"
	"reflect"
	"regexp"
	"sort"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The libyear phase compares the "not found" answers of an analysis with the
// names a registry had answered for in the stored inventory. Which stored
// rows are a registry's answer is one decision, libyearDataSource, written by
// the replace as data_source and read back here.

// Every status, and what it says about the registry. A new status must be
// added here, with the decision whether a row of that status is a registry's
// answer: TestLibyearStatusTableHoldsEveryStatusOfTheModel fails on a status
// constant of the model that this table does not hold. Until it is decided
// here, libyearDataSource stores a row of the new status as "package
// registry", and RepoLibyearNamesARegistryAnswered counts it as answered.
var libyearStatusRegistryAnswers = map[string]bool{
	model.LibyearResolved:          true,
	model.LibyearNoVersion:         true,
	model.LibyearNoReleaseDate:     true,
	model.LibyearNotOnRegistry:     false,
	model.LibyearBuiltInRepository: false,
	model.LibyearCannotBeAsked:     false,
	model.LibyearLookupFailed:      false,
	model.LibyearNoTimeline:        false,
}

func TestLibyearRegistryAnswerSourceByStatus(t *testing.T) {
	// The value the upgrade guide names for a row a registry answered for.
	if libyearRegistryAnswerSource != "package registry" {
		t.Errorf("the data source of a registry's answer is %q, want %q", libyearRegistryAnswerSource, "package registry")
	}
	for status, want := range libyearStatusRegistryAnswers {
		// The data source the replace writes for the status.
		if got := libyearDataSource(status) == libyearRegistryAnswerSource; got != want {
			t.Errorf("data_source of a %q row is %q; the status table says registry answer = %v", status, libyearDataSource(status), want)
		}
	}
	// Every status of the table but resolved has a wording (resolved shows
	// its number): a key that is no status of the model has none.
	for status := range libyearStatusRegistryAnswers {
		if status != model.LibyearResolved && model.LibyearStatusWording(status) == "" {
			t.Errorf("status %q has no wording: it is not a status of the model", status)
		}
	}
}

// libyearStatusConstRE matches the declaration of a libyear status in the
// model: an exported constant named Libyear... with a string value.
var libyearStatusConstRE = regexp.MustCompile(`(?m)^\s*(Libyear[A-Z]\w*)\s*=\s*"([^"]*)"`)

// libyearStatusesIn returns the libyear status constants a Go source
// declares, name to value. The caller takes the comments out first
// (srctest.StripGoComments), so that a constant named in prose is not one.
func libyearStatusesIn(strippedSrc string) map[string]string {
	out := map[string]string{}
	for _, m := range libyearStatusConstRE.FindAllStringSubmatch(strippedSrc, -1) {
		out[m[1]] = m[2]
	}
	return out
}

// libyearStatusTableGaps compares the statuses a source declares with a
// status table: the constants whose value the table does not hold, and the
// table's keys that are the value of no constant. Both sorted.
func libyearStatusTableGaps(declared map[string]string, table map[string]bool) (undecided, unknown []string) {
	values := map[string]bool{}
	for name, value := range declared {
		values[value] = true
		if _, ok := table[value]; !ok {
			undecided = append(undecided, name+" ("+value+")")
		}
	}
	for key := range table {
		if !values[key] {
			unknown = append(unknown, key)
		}
	}
	sort.Strings(undecided)
	sort.Strings(unknown)
	return undecided, unknown
}

// TestLibyearStatusTableHoldsEveryStatusOfTheModel: the table above holds
// every libyear status the model declares, and nothing else. The set is read
// from the model's source, so a status added there fails here until someone
// decides whether a row of that status is a registry's answer.
func TestLibyearStatusTableHoldsEveryStatusOfTheModel(t *testing.T) {
	declared := libyearStatusesIn(srctest.StripGoComments(srctest.PackageSource(t, "internal/model", 5)))
	// The model has eight today; fewer means this test no longer finds them.
	srctest.MinCount(t, "libyear status constants found in internal/model", len(declared), 8)
	// The scan reads the constants this file names.
	for name, value := range map[string]string{"LibyearResolved": model.LibyearResolved, "LibyearBuiltInRepository": model.LibyearBuiltInRepository} {
		if declared[name] != value {
			t.Fatalf("the scan of internal/model reads %s as %q; the constant is %q", name, declared[name], value)
		}
	}
	undecided, unknown := libyearStatusTableGaps(declared, libyearStatusRegistryAnswers)
	for _, status := range undecided {
		t.Errorf("the model declares the libyear status %s and libyearStatusRegistryAnswers does not hold it: decide whether a row of that status is a registry's answer, "+
			"add it to the table, and give libyearDataSource the same answer (until then it stores such a row as %q, which is read as answered)", status, libyearRegistryAnswerSource)
	}
	for _, key := range unknown {
		t.Errorf("libyearStatusRegistryAnswers holds %q, which is no libyear status of the model", key)
	}
}

// TestLibyearStatusScanSeesWhatItShould: the scan and the comparison behind
// the test above, on a source written for it. A new constant is found; one
// named only in a comment, one that is not exported, one that is not a string
// and one of another name are not.
func TestLibyearStatusScanSeesWhatItShould(t *testing.T) {
	const planted = `package model

const (
	// LibyearCommented = "commented"
	LibyearResolved = "resolved"
	LibyearNewOne   = "new_one" // LibyearTrailing = "trailing"
	libyearPrivate  = "private"
	LibyearCount    = 3
	OtherThing      = "other"
)
`
	declared := libyearStatusesIn(srctest.StripGoComments(planted))
	if want := map[string]string{"LibyearResolved": "resolved", "LibyearNewOne": "new_one"}; !reflect.DeepEqual(declared, want) {
		t.Fatalf("the scan found %v, want %v", declared, want)
	}
	undecided, unknown := libyearStatusTableGaps(declared, map[string]bool{"resolved": true, "gone_status": false})
	if !reflect.DeepEqual(undecided, []string{"LibyearNewOne (new_one)"}) {
		t.Errorf("undecided statuses: %v, want the new constant only", undecided)
	}
	if !reflect.DeepEqual(unknown, []string{"gone_status"}) {
		t.Errorf("unknown table keys: %v, want the key no constant has", unknown)
	}
	if undecided, unknown := libyearStatusTableGaps(declared, map[string]bool{"resolved": true, "new_one": false}); len(undecided)+len(unknown) != 0 {
		t.Errorf("a table that holds every status and nothing else: gaps %v, %v", undecided, unknown)
	}
}

// One row per status goes in through the one writer; the read returns the
// names a registry answered for, for the managers asked, each once.
func TestRepoLibyearNamesARegistryAnswered(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := seedLibyearRotationRepo(t, store, ctx, "stored-answers")
	otherRepo := seedLibyearRotationRepo(t, store, ctx, "stored-answers-other")

	row := func(manager, name, status, manifest string) *model.LibyearRow {
		return &model.LibyearRow{Name: name, PackageManager: manager, CurrentVersion: "1.0.0", Type: "runtime",
			Requirement: "1.0.0", Purl: "pkg:" + manager + "/" + name + "@1.0.0", Status: status,
			NoLibyear: status != model.LibyearResolved, ManifestPath: manifest}
	}
	var rows []*model.LibyearRow
	for status := range libyearStatusRegistryAnswers {
		rows = append(rows, row("npm", "npm-"+status, status, "package.json"))
	}
	rows = append(rows,
		// The same dependency declared by two manifests is one name.
		row("npm", "npm-"+model.LibyearResolved, model.LibyearResolved, "web/package.json"),
		row("maven", "org.example:answered", model.LibyearNoReleaseDate, "pom.xml"),
		row("maven", "org.example:private", model.LibyearNotOnRegistry, "pom.xml"),
		// A manager the caller does not ask about.
		row("pypi", "pypi-answered", model.LibyearResolved, "requirements.txt"),
	)
	if err := store.ReplaceRepoLibyear(ctx, repoID, rows, nil, model.InventoryCoverage{}); err != nil {
		t.Fatal(err)
	}
	// Another repository's answered row, of the same name as a private one here.
	if err := store.ReplaceRepoLibyear(ctx, otherRepo, []*model.LibyearRow{
		row("maven", "org.example:private", model.LibyearResolved, "pom.xml"),
	}, nil, model.InventoryCoverage{}); err != nil {
		t.Fatal(err)
	}

	got, err := store.RepoLibyearNamesARegistryAnswered(ctx, repoID, []string{"npm", "maven", "cargo"})
	if err != nil {
		t.Fatal(err)
	}
	for _, names := range got {
		sort.Strings(names)
	}
	want := map[string][]string{
		"npm":   {"npm-" + model.LibyearNoReleaseDate, "npm-" + model.LibyearNoVersion, "npm-" + model.LibyearResolved},
		"maven": {"org.example:answered"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("names a registry answered for:\n got %v\nwant %v", got, want)
	}

	// No manager asked: no names.
	for _, none := range [][]string{nil, {}} {
		if got, err := store.RepoLibyearNamesARegistryAnswered(ctx, repoID, none); err != nil || len(got) != 0 {
			t.Errorf("managers %#v: got %v, %v; want an empty answer and no error", none, got, err)
		}
	}
}

// A row written before 0.29.162 has no status. Until that release only a
// dependency its registry answered for had a row, written with the data
// source "package registry": it counts.
func TestRepoLibyearNamesARegistryAnsweredCountsARowWithNoStatus(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := seedLibyearRotationRepo(t, store, ctx, "stored-answers-old")
	// The insert of that time, column for column (no libyear_status).
	mustExecRetry(ctx, t, store, `
		INSERT INTO aveloxis_data.repo_deps_libyear
			(repo_id, name, requirement, type, package_manager,
			 current_version, latest_version, current_release_date, latest_release_date,
			 libyear, license, purl, tool_source, data_source, data_collection_date)
		VALUES ($1, 'old-dated', '^1.0.0', 'runtime', 'npm', '1.0.0', '2.0.0', '2021-01-01', '2024-01-01', 3.0, 'MIT',
		        'pkg:npm/old-dated@1.0.0', 'aveloxis-analysis', 'package registry', NOW()),
		       ($1, 'old-undated', '^1.0.0', 'runtime', 'npm', '1.0.0', '2.0.0', '', '', NULL, 'MIT',
		        'pkg:npm/old-undated@1.0.0', 'aveloxis-analysis', 'package registry', NOW())`, repoID)

	got, err := store.RepoLibyearNamesARegistryAnswered(ctx, repoID, []string{"npm"})
	if err != nil {
		t.Fatal(err)
	}
	sort.Strings(got["npm"])
	if want := map[string][]string{"npm": {"old-dated", "old-undated"}}; !reflect.DeepEqual(got, want) {
		t.Errorf("rows with no status: got %v, want %v", got, want)
	}
}

// A failed read is an error, never "no names" (the caller makes no claim on
// an error).
func TestRepoLibyearNamesARegistryAnsweredReturnsAReadError(t *testing.T) {
	store := openTestStore(t)
	repoID := seedLibyearRotationRepo(t, store, context.Background(), "stored-answers-err")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := store.RepoLibyearNamesARegistryAnswered(ctx, repoID, []string{"npm"})
	if err == nil {
		t.Fatalf("a cancelled read returned %v and no error", got)
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("the error %v does not carry the cancellation: a caller could not tell a stop from a failure", err)
	}
}
