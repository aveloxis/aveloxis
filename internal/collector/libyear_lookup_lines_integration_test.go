// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// The libyear phase's count lines, driven through the whole phase against a
// database and fake registries:
//
//   - when the replace of the inventory fails, the lines that describe the
//     lookups are still logged (they used to be lost with it), and the two
//     lines that say something was stored are not;
//   - the two counts on the "registry stopped answering" WARN count the same
//     thing, declarations;
//   - a lookup that gave no row and no error is not "answered with a
//     package";
//   - with several Maven repositories, the sample names every one of them,
//     and the WARN's limit is what the documentation says it is.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

const (
	libyearReplaceFailedMsg = "failed to replace the dependency inventory — the previous inventory is kept"
	libyearLicenseMsg       = "libyear license lookups failed without an answer — rows stored without a license, retried on the next analysis"
	libyearNonRegistryMsg   = "libyear: dependencies not from a registry were not looked up"
	libyearNameRejectedMsg  = "libyear: declared names that are not package names were given no row and not looked up"
)

// breakTheNextReplace makes the next replace of the fixture's inventory
// fail: a history row with the key of a current row, so the copy of the
// previous inventory to history is refused. The returned function removes
// it.
func (f *wholeReplaceFixture) breakTheNextReplace(t *testing.T) (mend func()) {
	t.Helper()
	tag, err := f.store.Pool().Exec(context.Background(),
		`INSERT INTO aveloxis_data.repo_deps_libyear_history (repo_deps_libyear_id, repo_id, name)
		 SELECT repo_deps_libyear_id, repo_id, name FROM aveloxis_data.repo_deps_libyear WHERE repo_id = $1 LIMIT 1`, f.repoID)
	if err != nil {
		t.Fatal(err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("planted %d history rows, want 1: the inventory is empty, so nothing would make the replace fail", tag.RowsAffected())
	}
	return func() {
		t.Helper()
		if _, err := f.store.Pool().Exec(context.Background(),
			`DELETE FROM aveloxis_data.repo_deps_libyear_history WHERE repo_id = $1`, f.repoID); err != nil {
			t.Fatal(err)
		}
	}
}

// A replace that fails. The lookups of the analysis happened whatever became
// of the replace, so the lines that count them are logged: the failures
// WARN, the not-found INFO, the own-build INFO, the rejected-name WARN and
// the non-registry INFO.
// Nothing was stored, so the two lines that say something was are not: the
// licence WARN ("rows stored without a license") and the WARN for a registry
// that stopped answering ("the rows are stored as not on the registry").
// The next analysis, whose replace works, raises both.
func TestLibyearAFailedReplaceLogsTheLookupsAndClaimsNothingStored(t *testing.T) {
	t.Cleanup(resetRegistryBreakers)
	a, b, c := uniq(t, "rf-a"), uniq(t, "rf-b"), uniq(t, "rf-c")
	module := "github.com/" + uniq(t, "rfowner") + "/mod"
	// A Maven build whose one dependency is on a module of its own, which
	// no registry has.
	group := "org.example." + strings.ReplaceAll(uniq(t, "rfown"), "-", "")
	var gone atomic.Bool
	f, logs := loggingWholeReplaceFixture(t, "replacefails", func(w http.ResponseWriter, r *http.Request) {
		p := r.URL.Path
		switch {
		case strings.HasSuffix(p, "/@latest"):
			_, _ = io.WriteString(w, `{"Version":"v1.2.0","Time":"2024-01-01T00:00:00Z"}`)
		case strings.Contains(p, "/@v/"):
			_, _ = io.WriteString(w, `{"Version":"v1.0.0","Time":"2021-01-01T00:00:00Z"}`)
		case strings.HasSuffix(p, "/maven-metadata.xml"):
			http.NotFound(w, r)
		case gone.Load() && strings.Contains(p, c):
			http.Error(w, "boom", http.StatusInternalServerError)
		case gone.Load():
			http.NotFound(w, r)
		default:
			_, _ = io.WriteString(w, npmAnswer)
		}
	})
	// No GitHub client: the Go module's licence lookup fails without an
	// answer at every analysis.
	f.ac.GitHubAPI = nil
	f.manifest(t, map[string]string{a: "1.0.0", b: "1.0.0", c: "1.0.0", "local-tool": "file:../tool", "not a name": "1.0.0"})
	f.writeClone(t, map[string]string{"go.mod": "module example.com/x\n\ngo 1.21\n\nrequire " + module + " v1.0.0\n"})
	f.writeClone(t, reactorOnlyClone(group, "1.0-SNAPSHOT"))
	f.scan(t)
	before := f.statuses(t)
	if before[a] != model.LibyearResolved || before[b] != model.LibyearResolved || before[c] != model.LibyearResolved || before[module] != model.LibyearResolved ||
		before[group+":a"] != model.LibyearBuiltInRepository || len(before) != 5 {
		t.Fatalf("the first analysis: statuses %v; want the three packages and the Go module resolved, and the build's own module built_in_repository", before)
	}
	if lines := records(t, logs, libyearLicenseMsg); len(lines) != 1 || lines[0]["failed_deps"] != float64(1) {
		t.Fatalf("the first analysis: licence WARN lines %v; want one, failed_deps 1 (the fixture moved)", lines)
	}

	// The registry stops finding a and b, and fails for c. The replace of
	// this analysis fails.
	gone.Store(true)
	forgetLibyearAnswers(t, "npm", a, b, c)
	mend := f.breakTheNextReplace(t)
	resetLog(logs)
	err := f.ac.scanLibyear(context.Background(), f.repoID, f.dir, f.ac.readClone(context.Background(), f.repoID, f.dir), nil, &AnalysisResult{})
	if err == nil || !strings.Contains(err.Error(), "replace dependency inventory") {
		t.Fatalf("scanLibyear returned %v; want the replace's failure", err)
	}
	if lines := records(t, logs, libyearReplaceFailedMsg); len(lines) != 1 || lines[0]["level"] != "ERROR" {
		t.Errorf("replace-failed ERROR lines %v, want one", lines)
	}
	lookupLines := func(when string) {
		t.Helper()
		if lines := records(t, logs, libyearFailuresMsg); len(lines) != 1 || lines[0]["manager"] != "npm" || lines[0]["failed_deps"] != float64(1) {
			t.Errorf("%s: failures WARN lines %v; want one for npm, failed_deps 1 (the 500)", when, lines)
		} else if s, _ := lines[0]["sample_error"].(string); !strings.Contains(s, "HTTP 500") {
			t.Errorf("%s: the failures WARN's sample %q is not the failure", when, s)
		}
		if lines := records(t, logs, libyearNotOnRegistriesMsg); len(lines) != 1 || lines[0]["manager"] != "npm" || lines[0]["deps"] != float64(2) {
			t.Errorf("%s: not-found INFO lines %v; want one for npm, deps 2", when, lines)
		}
		if lines := records(t, logs, libyearNonRegistryMsg); len(lines) != 1 || lines[0]["deps"] != float64(1) {
			t.Errorf("%s: non-registry INFO lines %v; want one, deps 1", when, lines)
		}
		if lines := records(t, logs, libyearNameRejectedMsg); len(lines) != 1 || lines[0]["deps"] != float64(1) {
			t.Errorf("%s: rejected-name WARN lines %v; want one, deps 1", when, lines)
		}
		if lines := records(t, logs, libyearBuiltInRepositoryMsg); len(lines) != 1 || lines[0]["deps"] != float64(1) {
			t.Errorf("%s: own-build INFO lines %v; want one, deps 1", when, lines)
		}
	}
	lookupLines("the analysis whose replace failed")
	if lines := records(t, logs, libyearStoppedAnsweringMsg); len(lines) != 0 {
		t.Errorf("the analysis whose replace failed said the rows are stored as not on the registry: %v", lines)
	}
	if lines := records(t, logs, libyearLicenseMsg); len(lines) != 0 {
		t.Errorf("the analysis whose replace failed said rows were stored without a license: %v", lines)
	}
	if got := f.statuses(t); fmt.Sprint(got) != fmt.Sprint(before) {
		t.Errorf("after a failed replace the inventory is %v; the previous one %v must stand", got, before)
	}
	if cov, _ := f.coverage(t); cov.LastAttemptResult != model.InventoryAttemptReplaceFailed {
		t.Errorf("the attempt recorded is %q, want %q", cov.LastAttemptResult, model.InventoryAttemptReplaceFailed)
	}

	// The replace works again. The stored inventory is still the first
	// analysis's, so this analysis has what to compare with and raises the
	// WARN; and its rows are stored, so the licence line is true.
	mend()
	resetLog(logs)
	f.scan(t)
	lookupLines("the next analysis")
	stopped := records(t, logs, libyearStoppedAnsweringMsg)
	if len(stopped) != 1 || stopped[0]["manager"] != "npm" || stopped[0]["not_found_deps"] != float64(2) || stopped[0]["answered_before"] != float64(2) {
		t.Errorf("the next analysis: stopped-answering WARN lines %v; want one for npm, not_found_deps 2, answered_before 2", stopped)
	}
	if lines := records(t, logs, libyearLicenseMsg); len(lines) != 1 {
		t.Errorf("the next analysis: licence WARN lines %v, want one", lines)
	}
	if got := f.statuses(t); got[a] != model.LibyearNotOnRegistry || got[b] != model.LibyearNotOnRegistry || got[c] != model.LibyearLookupFailed {
		t.Errorf("the next analysis: statuses %v; want a and b not_on_registry and c lookup_failed", got)
	}
}

// A stop during the replace is not a failure: nothing is logged, the lookup
// lines included.
func TestLibyearAStopDuringTheReplaceLogsNothing(t *testing.T) {
	a := uniq(t, "rs-a")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	f, logs := loggingWholeReplaceFixture(t, "replacestop", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	f.manifest(t, map[string]string{a: "1.0.0", "local-tool": "file:../tool"})
	// The stop arrives after the last lookup, where the stored inventory is
	// read: the replace then runs on a cancelled context.
	reader := &failingStoredAnswers{before: cancel}
	f.ac.libyearStored = reader
	err := f.ac.scanLibyear(ctx, f.repoID, f.dir, f.ac.readClone(ctx, f.repoID, f.dir), nil, &AnalysisResult{})
	if !errors.Is(err, context.Canceled) || !strings.Contains(fmt.Sprint(err), "replace dependency inventory") {
		t.Fatalf("scanLibyear returned %v; want the replace stopped by the cancellation", err)
	}
	if len(reader.asked) != 1 {
		t.Fatalf("the stored inventory was read %d times, want once: the stop never arrived, and the test proves nothing", len(reader.asked))
	}
	for _, line := range strings.Split(logs.String(), "\n") {
		if line != "" && !strings.Contains(line, `"msg":"scanning libyear"`) {
			t.Errorf("a stop during the replace logged: %s", line)
		}
	}
	if _, found := f.coverage(t); found {
		t.Error("a stop was recorded as an attempt that failed")
	}
}

// A stop during a registry lookup ends the phase there. The lookup that was
// stopped is not a failed lookup: it is not written down as one at any log
// level, the dependencies after it are not looked up, and the replace is
// never reached.
func TestLibyearAStopDuringALookupIsNotAFailedLookup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var asked atomic.Int32
	f, _ := loggingWholeReplaceFixture(t, "lookupstop", func(w http.ResponseWriter, r *http.Request) {
		if asked.Add(1) == 2 {
			cancel() // the stop arrives during the second of three lookups
			<-r.Context().Done()
			return
		}
		_, _ = io.WriteString(w, npmAnswer)
	})
	logs := &lockedBuffer{}
	f.ac.logger = slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	f.manifest(t, map[string]string{uniq(t, "ls-a"): "1.0.0", uniq(t, "ls-b"): "1.0.0", uniq(t, "ls-c"): "1.0.0"})
	err := f.ac.scanLibyear(ctx, f.repoID, f.dir, f.ac.readClone(ctx, f.repoID, f.dir), nil, &AnalysisResult{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("scanLibyear returned %v, want the cancellation", err)
	}
	if asked.Load() != 2 {
		t.Fatalf("the registry was asked %d times, want 2: the stop did not arrive during the second lookup, and the test proves nothing", asked.Load())
	}
	if strings.Contains(err.Error(), "replace dependency inventory") {
		t.Errorf("the phase went on to the replace after a stop during a lookup: %v", err)
	}
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `"msg":"libyear resolution failed"`) || strings.Contains(line, `"level":"WARN"`) || strings.Contains(line, `"level":"ERROR"`) {
			t.Errorf("a stop during a lookup was logged as a failure: %s", line)
		}
	}
	if got := f.inventory(t); len(got) != 0 {
		t.Errorf("a stopped analysis stored %v", got)
	}
}

// The WARN's two counts count the same thing. Three manifests declare the
// same two packages: six declarations answered "not found" (the INFO line's
// count), and all six are of names a registry had answered for.
func TestLibyearRegistryWarnCountsDeclarationsOnBothCounts(t *testing.T) {
	x, y, private := uniq(t, "units-x"), uniq(t, "units-y"), uniq(t, "units-private")
	reg := &switchedRegistry{}
	reg.out.Store([]string{private})
	f, logs := loggingWholeReplaceFixture(t, "units", reg.handler)
	f.manifest(t, map[string]string{x: "1.0.0", y: "1.0.0", private: "1.0.0"})
	body := fmt.Sprintf(`{"dependencies":{%q:"1.0.0",%q:"1.0.0"}}`, x, y)
	f.writeClone(t, map[string]string{"svc/package.json": body, "apps/web/package.json": body})
	f.scan(t)

	reg.all.Store(true)
	forgetLibyearAnswers(t, "npm", x, y, private)
	resetLog(logs)
	f.scan(t)
	warns := records(t, logs, libyearStoppedAnsweringMsg)
	if len(warns) != 1 {
		t.Fatalf("stopped-answering WARN lines = %d (%v), want 1", len(warns), warns)
	}
	// Seven declarations were answered "not found"; six of them are of the
	// two names a registry had answered for, and one is the private package.
	if warns[0]["not_found_deps"] != float64(7) || warns[0]["answered_before"] != float64(6) {
		t.Errorf("WARN record %v; want not_found_deps 7 and answered_before 6, both counted in declarations", warns[0])
	}
	if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["deps"] != warns[0]["not_found_deps"] {
		t.Errorf("not-found INFO lines %v; its count must be the WARN's not_found_deps", infos)
	}
}

// A lookup that gives no row and no error said nothing. It is a failed
// lookup, and it is not "answered with a package": beside dependencies a
// registry had answered for and now answers "not found" for, it does not
// stand for a registry that still answers.
func TestLibyearALookupWithNoRowAndNoErrorIsNotAnAnswerWithAPackage(t *testing.T) {
	a, b := uniq(t, "nrna-a"), uniq(t, "nrna-b")
	reg := &switchedRegistry{}
	f, logs := loggingWholeReplaceFixture(t, "norowanswer", reg.handler)
	f.manifest(t, map[string]string{a: "1.0.0", b: "1.0.0"})
	f.scan(t)

	reg.all.Store(true)
	forgetLibyearAnswers(t, "npm", a, b)
	// b's lookup is answered with nothing, from the cache.
	libyearRowCache.put(libyearCacheKey(model.LibyearDep{Name: b, Version: "1.0.0", Manager: "npm"}), nil, nil)
	resetLog(logs)
	f.scan(t)
	if got := f.statuses(t); got[a] != model.LibyearNotOnRegistry || got[b] != model.LibyearLookupFailed {
		t.Fatalf("statuses %v; want %s not_on_registry and %s lookup_failed", got, a, b)
	}
	if fails := records(t, logs, libyearFailuresMsg); len(fails) != 1 || fails[0]["failed_deps"] != float64(1) {
		t.Errorf("failures WARN lines %v; want one, failed_deps 1", fails)
	}
	warns := records(t, logs, libyearStoppedAnsweringMsg)
	if len(warns) != 1 || warns[0]["not_found_deps"] != float64(1) || warns[0]["answered_before"] != float64(1) || warns[0]["sample_dep"] != a {
		t.Errorf("stopped-answering WARN lines %v; want one, for %s: the lookup that said nothing is not a package the registry answered with", warns, a)
	}
}

// groupMavenRepository is a Maven repository that has every artifact of one
// group while on is set, and answers 404 for everything else.
func groupMavenRepository(t *testing.T, group string, on *atomic.Bool) string {
	t.Helper()
	groupPath := "/" + strings.ReplaceAll(group, ".", "/") + "/"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case !on.Load() || !strings.Contains(r.URL.Path, groupPath):
			http.NotFound(w, r)
		case strings.HasSuffix(r.URL.Path, "maven-metadata.xml"):
			_, _ = io.WriteString(w, mavenMetadataWithVersions)
		case strings.HasSuffix(r.URL.Path, ".pom"):
			w.Header().Set("Last-Modified", "Mon, 04 Jan 2021 00:00:00 GMT")
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// pomDeclaring is a pom.xml that declares the coordinates given at 1.0.
func pomDeclaring(coordinates ...string) string {
	var b strings.Builder
	b.WriteString(`<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>` +
		`<groupId>org.example.root</groupId><artifactId>app</artifactId><version>1.0</version><dependencies>`)
	for _, c := range coordinates {
		g, a, _ := strings.Cut(c, ":")
		b.WriteString(`<dependency><groupId>` + g + `</groupId><artifactId>` + a + `</artifactId><version>1.0</version></dependency>`)
	}
	b.WriteString(`</dependencies></project>`)
	return b.String()
}

// Two Maven repositories are configured (the default list has two), and the
// first starts answering "not found" for everything.
//
// A repository whose Maven dependencies were all on that one: nothing of the
// ecosystem is found, so the WARN is raised, and its sample names BOTH
// repositories, each with the URL asked there. (It used to name only the
// last one asked: the healthy one.)
//
// A repository with a dependency on each: the other repository still finds
// its artifact, so a lookup of the ecosystem was answered with a package and
// the WARN is not raised. That is the WARN's limit with several
// repositories, and it is what the documentation says: the artifact is
// stored not_on_registry and counted on the INFO line, whose sample also
// names both repositories.
func TestLibyearSeveralMavenRepositories(t *testing.T) {
	suffix := strings.ReplaceAll(uniq(t, "two"), "-", "")
	groupA, groupB := "org.rda"+suffix, "org.rdb"+suffix
	var aOn, bOn atomic.Bool
	bOn.Store(true)
	urlA, urlB := groupMavenRepository(t, groupA, &aOn), groupMavenRepository(t, groupB, &bOn)
	namesBoth := func(sample any, artifact string) bool {
		s, _ := sample.(string)
		path := "/" + strings.ReplaceAll(groupA, ".", "/") + "/" + artifact + "/maven-metadata.xml"
		return strings.Contains(s, urlA+path) && strings.Contains(s, urlB+path)
	}

	t.Run("every Maven dependency was on the repository that broke", func(t *testing.T) {
		aOn.Store(true)
		f, logs := loggingWholeReplaceFixture(t, "tworepos", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
		withMavenRepositories(t, urlA, urlB)
		f.writeClone(t, map[string]string{"pom.xml": pomDeclaring(groupA + ":only")})
		f.scan(t)
		if got := f.statuses(t); got[groupA+":only"] != model.LibyearResolved {
			t.Fatalf("the first analysis: statuses %v, want the artifact resolved", got)
		}
		aOn.Store(false)
		forgetLibyearAnswers(t, "maven", groupA+":only")
		resetLog(logs)
		f.scan(t)
		warns := records(t, logs, libyearStoppedAnsweringMsg)
		if len(warns) != 1 || warns[0]["manager"] != "maven" || warns[0]["answered_before"] != float64(1) {
			t.Fatalf("stopped-answering WARN lines %v; want one for maven, answered_before 1", warns)
		}
		if !namesBoth(warns[0]["sample_error"], "only") {
			t.Errorf("the WARN's sample_error %q does not name both repositories asked", warns[0]["sample_error"])
		}
		if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || !namesBoth(infos[0]["sample_error"], "only") {
			t.Errorf("not-found INFO lines %v; want one whose sample names both repositories asked", infos)
		}
	})

	t.Run("a dependency on each repository", func(t *testing.T) {
		aOn.Store(true)
		f, logs := loggingWholeReplaceFixture(t, "tworeposmixed", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
		withMavenRepositories(t, urlA, urlB)
		f.writeClone(t, map[string]string{"pom.xml": pomDeclaring(groupA+":lib", groupB+":lib")})
		f.scan(t)
		if got := f.statuses(t); got[groupA+":lib"] != model.LibyearResolved || got[groupB+":lib"] != model.LibyearResolved {
			t.Fatalf("the first analysis: statuses %v, want both resolved", got)
		}
		aOn.Store(false)
		forgetLibyearAnswers(t, "maven", groupA+":lib", groupB+":lib")
		resetLog(logs)
		f.scan(t)
		if got := f.statuses(t); got[groupA+":lib"] != model.LibyearNotOnRegistry || got[groupB+":lib"] != model.LibyearResolved {
			t.Fatalf("statuses %v; want the first repository's artifact not_on_registry and the other resolved", got)
		}
		// The limit: one repository of two stopped answering, and the WARN
		// is not raised, because a Maven dependency was still found.
		if warns := records(t, logs, libyearStoppedAnsweringMsg); len(warns) != 0 {
			t.Errorf("the WARN was raised though a Maven dependency was found on the other repository: %v (if this is now a per-repository signal, the documentation's limit must go with it)", warns)
		}
		if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["deps"] != float64(1) || !namesBoth(infos[0]["sample_error"], "lib") {
			t.Errorf("not-found INFO lines %v; want one, deps 1, whose sample names both repositories asked", infos)
		}
	})
}
