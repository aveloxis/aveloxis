// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// Each finding records when it ENTERED EXPOSURE in its repository
// (summary/70, 4.3). The digest mails findings by that time. First detection
// cannot serve: since 0.29.165 a successor carries its predecessor's first
// detection, so a finding that has only just become exposure (its package's
// version was worked out) carries an old date and would never be mailed.

func enteredExposure(t *testing.T, store *PostgresStore, ctx context.Context, repoID int64, vulnID string) *time.Time {
	t.Helper()
	var at *time.Time
	if err := store.pool.QueryRow(ctx, `SELECT entered_exposure_at FROM aveloxis_data.repo_deps_vulnerabilities
		WHERE repo_id = $1 AND vuln_id = $2`, repoID, vulnID).Scan(&at); err != nil {
		t.Fatal(err)
	}
	return at
}

func upsertOne(t *testing.T, store *PostgresStore, ctx context.Context, repoID int64, v model.VulnerabilityRow) {
	t.Helper()
	v.PackageName, v.Source = "p", "osv.dev"
	if v.Ecosystem == "" {
		v.Ecosystem = "PyPI"
	}
	if err := store.InsertVulnerabilityBatch(ctx, repoID, []*model.VulnerabilityRow{&v}); err != nil {
		t.Fatal(err)
	}
}

func TestEnteredExposureIsSetWhenTheClassBecomesExposure(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := vulnRepo(t, store, ctx, "entered-exposure")
	start := time.Now().Add(-time.Second)

	// By insert: an exposure row enters exposure now; a row of another class
	// (no declared version; the repository's own package) has no such time.
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "exposure", PackagePurl: "pkg:pypi/a@1.0", DependencyKind: "direct", VersionResolution: "locked"})
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "unpinned", PackagePurl: "pkg:pypi/b", DependencyKind: "direct", VersionResolution: "unpinned"})
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "self", PackagePurl: "pkg:pypi/own", DependencyKind: "self"})
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "action", PackagePurl: "pkg:githubactions/o/r@v4", Ecosystem: "githubactions", DependencyKind: "direct", VersionResolution: "unpinned"})
	entered := enteredExposure(t, store, ctx, repoID, "exposure")
	if entered == nil || entered.Before(start) {
		t.Fatalf("an exposure row inserted now entered exposure at %v", entered)
	}
	if at := enteredExposure(t, store, ctx, repoID, "action"); at == nil {
		t.Error("a GitHub Actions finding at a floating ref is exposure and must have the time")
	}
	for _, id := range []string{"unpinned", "self"} {
		if at := enteredExposure(t, store, ctx, repoID, id); at != nil {
			t.Errorf("%s is not exposure and entered exposure at %v", id, at)
		}
	}

	// Seen again, still exposure: the time does not move.
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "exposure", PackagePurl: "pkg:pypi/a@1.0", DependencyKind: "direct", VersionResolution: "locked"})
	if at := enteredExposure(t, store, ctx, repoID, "exposure"); !at.Equal(*entered) {
		t.Errorf("seen again: entered exposure moved from %v to %v", entered, at)
	}

	// By a change in place: the requirement was edited at an unchanged purl
	// (no version -> a version is declared), and the repository's own
	// package became an ordinary dependency.
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "unpinned", PackagePurl: "pkg:pypi/b", DependencyKind: "direct", VersionResolution: "range-floor"})
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "self", PackagePurl: "pkg:pypi/own", DependencyKind: "direct", VersionResolution: "exact"})
	for _, id := range []string{"unpinned", "self"} {
		if at := enteredExposure(t, store, ctx, repoID, id); at == nil || at.Before(start) {
			t.Errorf("%s became exposure in place; entered exposure at %v, want now", id, at)
		}
	}

	// By reopening: closed, then reported again.
	if _, err := closeStaleUnderLock(ctx, t, store, repoID, nil, nil, false, nil, model.DecisionGuard{}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(10 * time.Millisecond)
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "exposure", PackagePurl: "pkg:pypi/a@1.0", DependencyKind: "direct", VersionResolution: "locked"})
	if at := enteredExposure(t, store, ctx, repoID, "exposure"); at == nil || !at.After(*entered) {
		t.Errorf("reopened: entered exposure %v, want later than the first time %v", at, entered)
	}
}

// A successor of a finding that was itself exposure when it closed (a version
// bump to a still-affected version) takes its predecessor's time, so it is
// not mailed again. A predecessor with no time (written before this release)
// leaves the successor's NULL, and the digest reads first detection instead.
func TestEnteredExposureIsCarried(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := vulnRepo(t, store, ctx, "entered-carried")
	carried := time.Date(2024, 3, 1, 12, 0, 0, 0, time.UTC)

	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "carried", PackagePurl: "pkg:pypi/a@2.0", DependencyKind: "direct", VersionResolution: "locked",
		EnteredExposureCarried: true, EnteredExposureAt: &carried})
	if at := enteredExposure(t, store, ctx, repoID, "carried"); at == nil || !at.Equal(carried) {
		t.Errorf("a successor handed its predecessor's time: %v, want %v", at, carried)
	}
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "carried-unknown", PackagePurl: "pkg:pypi/b@2.0", DependencyKind: "direct", VersionResolution: "locked",
		EnteredExposureCarried: true})
	if at := enteredExposure(t, store, ctx, repoID, "carried-unknown"); at != nil {
		t.Errorf("a successor of a predecessor with no time: %v, want NULL (the digest reads first detection)", at)
	}

	// Reopened AND the target of a carry (a bump, then a revert): the
	// carried time wins over "now".
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "reverted", PackagePurl: "pkg:pypi/c@1.0", DependencyKind: "direct", VersionResolution: "locked"})
	if _, err := closeStaleUnderLock(ctx, t, store, repoID, []string{"carried|pkg:pypi/a@2.0", "carried-unknown|pkg:pypi/b@2.0"}, nil, false, nil, model.DecisionGuard{}); err != nil {
		t.Fatal(err)
	}
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "reverted", PackagePurl: "pkg:pypi/c@1.0", DependencyKind: "direct", VersionResolution: "locked",
		EnteredExposureCarried: true, EnteredExposureAt: &carried})
	if at := enteredExposure(t, store, ctx, repoID, "reverted"); at == nil || !at.Equal(carried) {
		t.Errorf("reopened and carried: %v, want the carried time %v", at, carried)
	}

	// A carry onto a row that is ALREADY open exposure does not overwrite
	// its own time (both versions were targets; one went away).
	own := enteredExposure(t, store, ctx, repoID, "carried")
	later := carried.Add(48 * time.Hour)
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "carried", PackagePurl: "pkg:pypi/a@2.0", DependencyKind: "direct", VersionResolution: "locked",
		EnteredExposureCarried: true, EnteredExposureAt: &later})
	if at := enteredExposure(t, store, ctx, repoID, "carried"); !at.Equal(*own) {
		t.Errorf("a carry onto an open exposure row moved its time from %v to %v", own, at)
	}

	// A carry never gives the time to a row that is not exposure.
	upsertOne(t, store, ctx, repoID, model.VulnerabilityRow{VulnID: "not-exposure", PackagePurl: "pkg:pypi/d", DependencyKind: "direct", VersionResolution: "unpinned",
		EnteredExposureCarried: true, EnteredExposureAt: &carried})
	if at := enteredExposure(t, store, ctx, repoID, "not-exposure"); at != nil {
		t.Errorf("a row that is not exposure was given %v", at)
	}
}

// The digest's window reads the time a finding entered exposure, or first
// detection where there is none.
func TestTheDigestReadsEnteredExposure(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := vulnRepo(t, store, ctx, "digest-entered")
	longAgo := time.Now().Add(-90 * 24 * time.Hour)
	since := time.Now().Add(-time.Hour)

	base := model.VulnerabilityRow{PackagePurl: "pkg:pypi/a@1.0", DependencyKind: "direct", VersionResolution: "locked", Severity: "CRITICAL", DependencyScope: "runtime"}
	// A successor: detected long ago (carried), in exposure only now. MAILED.
	v := base
	v.VulnID, v.FirstDetectedAt = "DG-newly-exposure", longAgo
	upsertOne(t, store, ctx, repoID, v)
	// A version bump: detected and in exposure long ago (both carried). NOT mailed.
	v = base
	v.VulnID, v.FirstDetectedAt, v.EnteredExposureCarried, v.EnteredExposureAt = "DG-bump", longAgo, true, &longAgo
	upsertOne(t, store, ctx, repoID, v)
	// A row from before this release: no entered time, detected now. MAILED.
	v = base
	v.VulnID = "DG-pre-release-new"
	upsertOne(t, store, ctx, repoID, v)
	// A row from before this release, detected long ago. NOT mailed.
	v = base
	v.VulnID, v.FirstDetectedAt = "DG-pre-release-old", longAgo
	upsertOne(t, store, ctx, repoID, v)
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET entered_exposure_at = NULL
		WHERE repo_id = $1 AND vuln_id LIKE 'DG-pre-release-%'`, repoID)

	items, err := store.GetNewVulnerabilityFindings(ctx, since, time.Now().Add(time.Hour), "LOW", true, true)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]bool{}
	for _, it := range items {
		if it.RepoID == repoID {
			got[it.VulnID] = true
		}
	}
	want := map[string]bool{"DG-newly-exposure": true, "DG-pre-release-new": true}
	for _, id := range []string{"DG-newly-exposure", "DG-bump", "DG-pre-release-new", "DG-pre-release-old"} {
		if got[id] != want[id] {
			t.Errorf("%s: in the digest %v, want %v", id, got[id], want[id])
		}
	}
}

// The predicate's constants and its builder are one spelling.
func TestExposurePredicateHasOneSpelling(t *testing.T) {
	if want := " AND " + exposureExprSQL("dependency_kind", "version_resolution", "ecosystem"); exposurePredicateSQL != want {
		t.Errorf("exposurePredicateSQL = %q\nbuilder gives %q", exposurePredicateSQL, want)
	}
	if want := " AND " + exposureExprSQL("v.dependency_kind", "v.version_resolution", "v.ecosystem"); exposurePredicateSQLv != want {
		t.Errorf("exposurePredicateSQLv = %q\nbuilder gives %q", exposurePredicateSQLv, want)
	}
}

// The finding writes spell their class expressions as text (the
// write-policy analyzer cannot read a concatenated statement); each is the
// builder's. The upsert's entry into exposure and the refused-answer
// update's (R7W-7) are one rule, enteredExposureCaseSQL, the update with its
// one more arm for a finding it leaves closed.
func TestTheFindingWritesSpellTheEntryIntoExposureAsOneRule(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func (s *PostgresStore) InsertVulnerabilityBatch("))
	flat := strings.Join(strings.Fields(body), " ")
	if n := strings.Count(body, enteredNewClassInsertSQL); n != 1 {
		t.Errorf("the class an inserted row has appears %d time(s) in the insert, want 1:\n%s", n, enteredNewClassInsertSQL)
	}
	for name, rule := range map[string]string{
		"the upsert, which reopens a closed finding": enteredExposureCaseSQL(enteredNewClassUpdateSQL, "$22::boolean", "$23::timestamptz", false),
		"the refused-answer update, which does not":  enteredExposureCaseSQL(enteredNewClassRefusedSQL, "$10::boolean", "$11::timestamptz", true),
	} {
		if n := strings.Count(flat, rule); n != 1 {
			t.Errorf("%s: the entry into exposure appears %d time(s), want 1:\n%s", name, n, rule)
		}
	}
	if n := strings.Count(body, "<> 'self'"); n != 5 {
		t.Errorf("the finding writes spell the predicate %d times; the insert's one and the two rules' two each are all they may", n)
	}
}

// enteredExposureCaseSQL is entered_exposure_at for a write of an existing
// finding: kept when the row is not exposure after the write, or was open
// exposure before it (and, staysClosed, when the write leaves it closed);
// otherwise the predecessor's carried time when one is handed in, else now.
func enteredExposureCaseSQL(newClass, carried, carriedAt string, staysClosed bool) string {
	const keep = " THEN repo_deps_vulnerabilities.entered_exposure_at"
	rule := "CASE WHEN NOT (" + newClass + ")" + keep +
		" WHEN repo_deps_vulnerabilities.resolved_at IS NULL AND (" + enteredOldClassSQL + ")" + keep
	if staysClosed {
		rule += " WHEN repo_deps_vulnerabilities.resolved_at IS NOT NULL" + keep
	}
	return rule + " WHEN " + carried + " THEN " + carriedAt + " ELSE NOW() END"
}

// exposureExprSQL is the predicate itself, over the three operands it reads.
// The two constants in vuln_exposure.go stay constants (other constants are
// built from them); TestExposurePredicateHasOneSpelling holds them equal to
// this. The upsert spells the class a row HAD and the class it is ABOUT TO
// HAVE as text (entered_exposure_at, 0.29.166), and
// TestTheFindingWritesSpellTheEntryIntoExposureAsOneRule holds that text
// equal to this, so those cannot drift from the reads.
func exposureExprSQL(kind, resolution, ecosystem string) string {
	return `COALESCE(` + kind + `, '') <> 'self' AND NOT (COALESCE(` + resolution + `, '') = 'unpinned' AND COALESCE(` + ecosystem + `, '') <> 'githubactions')`
}

// The three classes the upsert compares to decide entered_exposure_at, all
// from exposureExprSQL. The statement spells them out as text, because the
// write-policy analyzer reads SQL literals and cannot see through a Go
// concatenation (a concatenated statement is not judged at all);
// TestTheFindingWritesSpellTheEntryIntoExposureAsOneRule holds the text equal
// to these. The class a row is about to have reads the incoming
// kind and resolution; the ecosystem is never updated, so on a conflict it is
// the stored one.
var (
	enteredNewClassInsertSQL = exposureExprSQL("$19::text", "$18::text", "$6::text")
	enteredNewClassUpdateSQL = exposureExprSQL("EXCLUDED.dependency_kind", "EXCLUDED.version_resolution", "repo_deps_vulnerabilities.ecosystem")
	enteredOldClassSQL       = exposureExprSQL("repo_deps_vulnerabilities.dependency_kind", "repo_deps_vulnerabilities.version_resolution", "repo_deps_vulnerabilities.ecosystem")
	// The refused-answer update's (R7W-7): the incoming kind and
	// resolution are its $6 and $5.
	enteredNewClassRefusedSQL = exposureExprSQL("$6::text", "$5::text", "repo_deps_vulnerabilities.ecosystem")
)

// R7W-7 (review round 1 of 0.29.301, pre-existing since 0.29.171): an
// answer older than the one that last decided a finding is refused by the
// upsert, and the UPDATE ahead of it still takes the target's
// classification. A finding that was not exposure (no version declared)
// and becomes exposure there (a version is locked) entered exposure then;
// with entered_exposure_at left NULL the digest read its old first
// detection and no digest ever listed it.
func TestARefusedAnswerThatMakesAFindingExposureTimesItsEntry(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repoID := vulnRepo(t, store, ctx, "refused-entry")
	longAgo := time.Now().Add(-90 * 24 * time.Hour)
	decided := time.Now().Add(-time.Minute)
	older := decided.Add(-time.Hour)
	base := model.VulnerabilityRow{PackagePurl: "pkg:pypi/a", DependencyKind: "direct", Severity: "CRITICAL",
		DependencyScope: "runtime", FirstDetectedAt: longAgo}
	for _, id := range []string{"DG-refused-entry", "DG-refused-closed"} {
		v := base
		v.VulnID, v.VersionResolution, v.AskedAt = id, "unpinned", decided
		upsertOne(t, store, ctx, repoID, v)
	}
	mustExecRetry(ctx, t, store, `UPDATE aveloxis_data.repo_deps_vulnerabilities SET resolved_at = NOW()
		WHERE repo_id = $1 AND vuln_id = 'DG-refused-closed'`, repoID)
	since, err := store.DatabaseNow(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"DG-refused-entry", "DG-refused-closed"} {
		v := base
		v.VulnID, v.VersionResolution, v.AskedAt = id, "locked", older
		upsertOne(t, store, ctx, repoID, v)
	}
	var resolution string
	if err := store.pool.QueryRow(ctx, `SELECT version_resolution FROM aveloxis_data.repo_deps_vulnerabilities
		WHERE repo_id = $1 AND vuln_id = 'DG-refused-entry'`, repoID).Scan(&resolution); err != nil {
		t.Fatal(err)
	}
	if resolution != "locked" {
		t.Fatalf("the refused answer's classification was not taken (version_resolution %q): the premise of this test is gone", resolution)
	}
	if at := enteredExposure(t, store, ctx, repoID, "DG-refused-entry"); at == nil || at.Before(since) {
		t.Errorf("an open finding that became exposure through the refused-answer update entered exposure at %v, want a time at or after %v", at, since)
	}
	// A closed finding is not in exposure, whatever its class: it keeps no
	// time, and enters exposure when a write reopens it.
	if at := enteredExposure(t, store, ctx, repoID, "DG-refused-closed"); at != nil {
		t.Errorf("a closed finding was given an entry into exposure %v by the refused-answer update", at)
	}
	items, err := store.GetNewVulnerabilityFindings(ctx, since, time.Now().Add(time.Hour), "LOW", true, true)
	if err != nil {
		t.Fatal(err)
	}
	listed := false
	for _, it := range items {
		listed = listed || (it.RepoID == repoID && it.VulnID == "DG-refused-entry")
	}
	if !listed {
		t.Error("the finding that entered exposure is in no digest's window: the next digest must list it")
	}
}
