// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// A registry's "not found" is an answer and is logged at INFO. A registry or
// mirror that starts answering "not found" for every coordinate (a wrong
// path in collection.maven_repositories, an endpoint that moved) would then
// raise no warning at all. The libyear phase therefore compares the
// dependencies answered "not found" with the repository's own stored
// inventory: when no lookup of an ecosystem was answered with a package and
// a registry had answered, before, for dependencies now answered "not
// found", it logs one WARN for that ecosystem. A repository whose
// dependencies were never on a registry (private packages) has no such
// stored answer and stays on the INFO line.
//
// These tests drive the whole phase against a database and a fake registry,
// two analyses each: the first stores the inventory the second is compared
// with.

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

const (
	libyearStoppedAnsweringMsg = "libyear: dependencies a registry answered for before are answered not found now, and no dependency of this ecosystem was found " +
		"(check the registry, and for Maven collection.maven_repositories, before the dependencies; the rows are stored as not on the registry " +
		"and are looked up again when the cached answers expire)"
	libyearStoredUnreadMsg = "libyear: the stored inventory could not be read, so this analysis's not-found answers were not compared with it"
)

// pypiAnswer is a PyPI body for any package: two versions, both dated.
const pypiAnswer = `{"info":{"version":"2.0.0","license":"MIT"},"releases":{` +
	`"1.0.0":[{"upload_time":"2021-01-01T00:00:00"}],"2.0.0":[{"upload_time":"2024-01-01T00:00:00"}]}}`

// switchedRegistry answers for npm and PyPI packages until a name is put
// out; a name that is out, or every name once all is set, gets a 404.
type switchedRegistry struct {
	all atomic.Bool
	out atomic.Value // []string: path fragments answered 404
	// fail holds path fragments answered 500.
	fail atomic.Value
}

func (s *switchedRegistry) fragments(v *atomic.Value) []string {
	l, _ := v.Load().([]string)
	return l
}

func (s *switchedRegistry) handler(w http.ResponseWriter, r *http.Request) {
	for _, frag := range s.fragments(&s.fail) {
		if strings.Contains(r.URL.Path, frag) {
			http.Error(w, "boom", http.StatusInternalServerError)
			return
		}
	}
	if s.all.Load() {
		http.NotFound(w, r)
		return
	}
	for _, frag := range s.fragments(&s.out) {
		if strings.Contains(r.URL.Path, frag) {
			http.NotFound(w, r)
			return
		}
	}
	if strings.HasPrefix(r.URL.Path, "/pypi/") {
		_, _ = io.WriteString(w, pypiAnswer)
		return
	}
	_, _ = io.WriteString(w, npmAnswer)
}

// forgetLibyearAnswers drops the process-wide registry cache's answers for
// the names given, as their expiry would: the next lookup asks the registry.
func forgetLibyearAnswers(t *testing.T, manager string, names ...string) {
	t.Helper()
	libyearRowCache.mu.Lock()
	defer libyearRowCache.mu.Unlock()
	for _, name := range names {
		prefix := manager + "\x00" + name + "\x00"
		found := false
		for key := range libyearRowCache.entries {
			if strings.HasPrefix(key, prefix) {
				delete(libyearRowCache.entries, key)
				found = true
			}
		}
		if !found {
			t.Fatalf("no cached answer for %s %s: the cache key moved, or the lookup never ran", manager, name)
		}
	}
}

// requirements writes the clone's requirements.txt, each name pinned at 1.0.0.
func (f *wholeReplaceFixture) requirements(t *testing.T, names ...string) {
	t.Helper()
	var b strings.Builder
	for _, n := range names {
		b.WriteString(n + "==1.0.0\n")
	}
	if err := os.WriteFile(filepath.Join(f.dir, "requirements.txt"), []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
}

// resetLog empties the fixture's log between two analyses.
func resetLog(logs *lockedBuffer) {
	logs.mu.Lock()
	defer logs.mu.Unlock()
	logs.buf.Reset()
}

// warnsAndErrors are the log's records at WARN or above.
func warnsAndErrors(t *testing.T, logs *lockedBuffer) []string {
	t.Helper()
	var out []string
	for _, line := range strings.Split(logs.String(), "\n") {
		if strings.Contains(line, `"level":"WARN"`) || strings.Contains(line, `"level":"ERROR"`) {
			out = append(out, line)
		}
	}
	return out
}

// The alarm. Both dependencies resolve at the first analysis. The registry
// then answers 404 for everything. While the cached answers stand, the rows
// are still the registry's answers and nothing is said. Once they have
// expired, both lookups are answered "not found": one WARN for the
// ecosystem, with the counts, a dependency that changed and its answer. The
// analysis after that has no stored answer to compare with, and is silent.
func TestLibyearWarnsWhenARegistryStopsFindingWhatItAnsweredFor(t *testing.T) {
	a, b := uniq(t, "out-a"), uniq(t, "out-b")
	reg := &switchedRegistry{}
	f, logs := loggingWholeReplaceFixture(t, "stopped", reg.handler)
	f.manifest(t, map[string]string{a: "1.0.0", b: "1.0.0"})
	f.scan(t)
	if got := f.statuses(t); got[a] != model.LibyearResolved || got[b] != model.LibyearResolved {
		t.Fatalf("the first analysis: statuses %v, want both resolved", got)
	}
	if w := warnsAndErrors(t, logs); len(w) != 0 {
		t.Fatalf("the first analysis warned: %v", w)
	}

	// The registry stops finding anything. The answers of the last day are
	// still in the cache and are this analysis's answers.
	reg.all.Store(true)
	resetLog(logs)
	f.scan(t)
	if got := f.statuses(t); got[a] != model.LibyearResolved || got[b] != model.LibyearResolved {
		t.Fatalf("with the cached answers: statuses %v, want both resolved", got)
	}
	if w := warnsAndErrors(t, logs); len(w) != 0 {
		t.Fatalf("with the cached answers the analysis warned: %v", w)
	}

	// The cached answers expire.
	forgetLibyearAnswers(t, "npm", a, b)
	resetLog(logs)
	f.scan(t)
	warns := records(t, logs, libyearStoppedAnsweringMsg)
	if len(warns) != 1 {
		t.Fatalf("WARN lines for the registry that stopped answering = %d (%v), want 1; the log:\n%s", len(warns), warns, logs.String())
	}
	w := warns[0]
	if w["level"] != "WARN" || w["manager"] != "npm" || w["repo_id"] != float64(f.repoID) ||
		w["not_found_deps"] != float64(2) || w["answered_before"] != float64(2) {
		t.Errorf("WARN record %v; want level WARN, manager npm, this repository, not_found_deps 2, answered_before 2", w)
	}
	first := min(a, b)
	if w["sample_dep"] != first {
		t.Errorf("sample_dep %v, want %s (the first by name of the dependencies that changed)", w["sample_dep"], first)
	}
	if s, _ := w["sample_error"].(string); !strings.Contains(s, "HTTP 404") || !strings.Contains(s, first) {
		t.Errorf("sample_error %q does not carry the sample dependency's own answer", s)
	}
	// The INFO line is as it was, and the rows are stored as the registry
	// answered.
	if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["deps"] != float64(2) || infos[0]["manager"] != "npm" {
		t.Errorf("not-found INFO lines %v; want one for npm, deps 2", infos)
	}
	if got := f.statuses(t); got[a] != model.LibyearNotOnRegistry || got[b] != model.LibyearNotOnRegistry || len(got) != 2 {
		t.Errorf("statuses %v; want both not_on_registry", got)
	}
	if fails := records(t, logs, libyearFailuresMsg); len(fails) != 0 {
		t.Errorf("a not-found answer was counted as a failure: %v", fails)
	}

	// The next analysis: the stored inventory holds no registry answer now.
	resetLog(logs)
	f.scan(t)
	if w := warnsAndErrors(t, logs); len(w) != 0 {
		t.Errorf("the analysis after the alarm warned again: %v", w)
	}
	if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["deps"] != float64(2) {
		t.Errorf("not-found INFO lines %v; want one, deps 2", infos)
	}
}

// Dependencies that were never on a registry (private packages): every
// lookup is answered "not found" at every analysis, the stored inventory
// holds no registry answer, and nothing is warned. One INFO line, as before.
func TestLibyearNotFoundWithNoStoredRegistryAnswerIsInfoOnly(t *testing.T) {
	a, b := uniq(t, "priv-a"), uniq(t, "priv-b")
	reg := &switchedRegistry{}
	reg.all.Store(true)
	f, logs := loggingWholeReplaceFixture(t, "private", reg.handler)
	f.manifest(t, map[string]string{a: "1.0.0", b: "1.0.0"})
	for cycle := 1; cycle <= 2; cycle++ {
		if cycle == 2 {
			forgetLibyearAnswers(t, "npm", a, b)
			resetLog(logs)
		}
		f.scan(t)
		if w := warnsAndErrors(t, logs); len(w) != 0 {
			t.Errorf("analysis %d of a repository whose packages were never on the registry warned: %v", cycle, w)
		}
		if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["deps"] != float64(2) || infos[0]["level"] != "INFO" {
			t.Errorf("analysis %d: not-found INFO lines %v; want one at INFO, deps 2", cycle, infos)
		}
	}
}

// One dependency is still found: the registry answers, so a dependency it
// no longer has is that dependency's matter. No WARN.
func TestLibyearNoRegistryWarnWhenSomeLookupIsAnswered(t *testing.T) {
	a, b := uniq(t, "some-a"), uniq(t, "some-b")
	reg := &switchedRegistry{}
	f, logs := loggingWholeReplaceFixture(t, "some", reg.handler)
	f.manifest(t, map[string]string{a: "1.0.0", b: "1.0.0"})
	f.scan(t)

	reg.out.Store([]string{b})
	forgetLibyearAnswers(t, "npm", a, b)
	resetLog(logs)
	f.scan(t)
	if w := warnsAndErrors(t, logs); len(w) != 0 {
		t.Errorf("warned though the registry answered for one dependency: %v", w)
	}
	if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["deps"] != float64(1) {
		t.Errorf("not-found INFO lines %v; want one, deps 1", infos)
	}
	if got := f.statuses(t); got[a] != model.LibyearResolved || got[b] != model.LibyearNotOnRegistry {
		t.Errorf("statuses %v; want %s resolved and %s not_on_registry", got, a, b)
	}
}

// A dependency the registry answered for fails without an answer, beside a
// private one answered "not found" as always: the failure has its own WARN,
// and the "not found" is of a dependency no registry ever answered for.
func TestLibyearNoRegistryWarnForAFailureBesideAPrivatePackage(t *testing.T) {
	public, private := uniq(t, "mix-public"), uniq(t, "mix-private")
	reg := &switchedRegistry{}
	reg.out.Store([]string{private})
	f, logs := loggingWholeReplaceFixture(t, "mix", reg.handler)
	f.manifest(t, map[string]string{public: "1.0.0", private: "1.0.0"})
	f.scan(t)
	if got := f.statuses(t); got[public] != model.LibyearResolved || got[private] != model.LibyearNotOnRegistry {
		t.Fatalf("the first analysis: statuses %v", got)
	}

	reg.fail.Store([]string{public})
	forgetLibyearAnswers(t, "npm", public, private)
	resetLog(logs)
	f.scan(t)
	if warns := records(t, logs, libyearStoppedAnsweringMsg); len(warns) != 0 {
		t.Errorf("a failed lookup beside a private package was reported as a registry that stopped answering: %v", warns)
	}
	if fails := records(t, logs, libyearFailuresMsg); len(fails) != 1 || fails[0]["failed_deps"] != float64(1) {
		t.Errorf("failure WARN lines %v; want one, failed_deps 1", fails)
	}
	if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["deps"] != float64(1) {
		t.Errorf("not-found INFO lines %v; want one, deps 1", infos)
	}
}

// failingStoredAnswers is a stored-inventory reader that fails, and says
// what it was asked. It hands back names beside its error, as no real
// reader does: a caller that went on to compare after a failed read would
// make a claim with them, and the tests that use it would see it.
type failingStoredAnswers struct {
	err      error
	names    map[string][]string
	before   func()
	asked    [][]string
	askedFor []int64
}

func (r *failingStoredAnswers) RepoLibyearNamesARegistryAnswered(_ context.Context, repoID int64, managers []string) (map[string][]string, error) {
	r.asked = append(r.asked, append([]string(nil), managers...))
	r.askedFor = append(r.askedFor, repoID)
	if r.before != nil {
		r.before()
	}
	return r.names, r.err
}

// The stored inventory cannot be read: that is not "no stored answers". The
// error is logged, nothing is claimed about the registry, and the analysis
// goes on to replace the inventory. The line says only what is known when it
// is written: the replace has not been tried yet.
func TestLibyearMakesNoRegistryClaimWhenTheStoredInventoryCannotBeRead(t *testing.T) {
	a, b := uniq(t, "unread-a"), uniq(t, "unread-b")
	reg := &switchedRegistry{}
	f, logs := loggingWholeReplaceFixture(t, "unread", reg.handler)
	f.manifest(t, map[string]string{a: "1.0.0", b: "1.0.0"})
	f.scan(t)

	reg.all.Store(true)
	forgetLibyearAnswers(t, "npm", a, b)
	// The names the store would have given, beside the error: comparing
	// with them would raise the warning.
	reader := &failingStoredAnswers{err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}, names: map[string][]string{"npm": {a, b}}}
	f.ac.libyearStored = reader
	resetLog(logs)
	f.scan(t)

	if len(reader.asked) != 1 || len(reader.asked[0]) != 1 || reader.asked[0][0] != "npm" || reader.askedFor[0] != f.repoID {
		t.Fatalf("the stored inventory was asked %v for repositories %v; want once, for npm, for this repository", reader.asked, reader.askedFor)
	}
	if warns := records(t, logs, libyearStoppedAnsweringMsg); len(warns) != 0 {
		t.Errorf("a claim about the registry was made on a failed read: %v", warns)
	}
	unread := records(t, logs, libyearStoredUnreadMsg)
	if len(unread) != 1 {
		t.Fatalf("lines for the failed read = %d (%v), want 1; the log:\n%s", len(unread), unread, logs.String())
	}
	if s, _ := unread[0]["error"].(string); unread[0]["level"] != "WARN" || unread[0]["repo_id"] != float64(f.repoID) || s != "read tcp: connection reset by peer" {
		t.Errorf("failed-read record %v; want level WARN, this repository and the read's error", unread[0])
	}
	if got := f.statuses(t); got[a] != model.LibyearNotOnRegistry || got[b] != model.LibyearNotOnRegistry {
		t.Errorf("statuses %v; the analysis must go on to replace the inventory (both not_on_registry)", got)
	}
	if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["deps"] != float64(2) {
		t.Errorf("not-found INFO lines %v; want one, deps 2", infos)
	}
}

// A stop arrives while the stored inventory is read: nothing is logged, the
// phase returns the cancellation, and the previous inventory stands.
func TestLibyearRegistryComparisonIsSilentOnAStop(t *testing.T) {
	a, b := uniq(t, "stop-a"), uniq(t, "stop-b")
	reg := &switchedRegistry{}
	f, logs := loggingWholeReplaceFixture(t, "stopcmp", reg.handler)
	f.manifest(t, map[string]string{a: "1.0.0", b: "1.0.0"})
	f.scan(t)

	reg.all.Store(true)
	forgetLibyearAnswers(t, "npm", a, b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reader := &failingStoredAnswers{err: fmt.Errorf("names a registry answered for: %w", context.Canceled), before: cancel,
		names: map[string][]string{"npm": {a, b}}}
	f.ac.libyearStored = reader
	resetLog(logs)
	err := f.ac.scanLibyear(ctx, f.repoID, f.dir, f.ac.readClone(ctx, f.repoID, f.dir), nil, &AnalysisResult{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("scanLibyear returned %v, want the cancellation", err)
	}
	if len(reader.asked) != 1 {
		t.Fatalf("the stored inventory was read %d times, want once (the stop must arrive there)", len(reader.asked))
	}
	if w := warnsAndErrors(t, logs); len(w) != 0 {
		t.Errorf("a stop was logged as a failure: %v", w)
	}
	if got := f.statuses(t); got[a] != model.LibyearResolved || got[b] != model.LibyearResolved {
		t.Errorf("statuses %v; the previous inventory must stand (both resolved)", got)
	}
}

// Two ecosystems, one registry stops answering: one WARN, naming it. Its two
// counts are different things: every dependency answered "not found" (one
// was never on the registry), and those a registry had answered for.
func TestLibyearRegistryWarnNamesOnlyTheEcosystemThatStopped(t *testing.T) {
	// The private package is first by name; the sample must still be the
	// first of those whose answer changed.
	n1, n2, private := uniq(t, "two-npm-b"), uniq(t, "two-npm-c"), uniq(t, "two-npm-a-private")
	p1, p2 := uniq(t, "two-pypi-a"), uniq(t, "two-pypi-b")
	reg := &switchedRegistry{}
	// npm's paths are the bare names; PyPI's are under /pypi/.
	reg.out.Store([]string{"/" + private})
	f, logs := loggingWholeReplaceFixture(t, "two", reg.handler)
	f.manifest(t, map[string]string{n1: "1.0.0", n2: "1.0.0", private: "1.0.0"})
	f.requirements(t, p1, p2)
	f.scan(t)
	if got := f.statuses(t); len(got) != 5 || got[n1] != model.LibyearResolved || got[p1] != model.LibyearResolved || got[private] != model.LibyearNotOnRegistry {
		t.Fatalf("the first analysis: statuses %v, want four resolved rows and the private package not_on_registry", got)
	}
	if w := warnsAndErrors(t, logs); len(w) != 0 {
		t.Fatalf("the first analysis warned: %v", w)
	}

	reg.out.Store([]string{"/" + private, "/" + n1, "/" + n2})
	forgetLibyearAnswers(t, "npm", n1, n2, private)
	forgetLibyearAnswers(t, "pypi", p1, p2)
	resetLog(logs)
	f.scan(t)
	warns := records(t, logs, libyearStoppedAnsweringMsg)
	if len(warns) != 1 || warns[0]["manager"] != "npm" || warns[0]["not_found_deps"] != float64(3) || warns[0]["answered_before"] != float64(2) {
		t.Errorf("WARN lines %v; want one, for npm, not_found_deps 3, answered_before 2", warns)
	}
	if len(warns) == 1 {
		if warns[0]["sample_dep"] != n1 {
			t.Errorf("sample_dep %v, want %s: a dependency a registry had answered for, not the private one", warns[0]["sample_dep"], n1)
		}
		// The answer about the sample dependency itself, whichever of the
		// three was looked up first (the INFO line's sample is that one).
		if s, _ := warns[0]["sample_error"].(string); !strings.Contains(s, n1) {
			t.Errorf("sample_error %q; want the answer about %s, the sample dependency", s, n1)
		}
	}
	if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 1 || infos[0]["manager"] != "npm" || infos[0]["deps"] != float64(3) {
		t.Errorf("not-found INFO lines %v; want one for npm, deps 3", infos)
	}
	if got := f.statuses(t); got[n1] != model.LibyearNotOnRegistry || got[n2] != model.LibyearNotOnRegistry ||
		got[p1] != model.LibyearResolved || got[p2] != model.LibyearResolved {
		t.Errorf("statuses %v; want npm not_on_registry and pypi resolved", got)
	}
}

// reactorOnlyClone is a two-module reactor of group g at buildVersion whose
// only dependency is module b's on module a.
func reactorOnlyClone(g, buildVersion string) map[string]string {
	parent := `<parent><groupId>` + g + `</groupId><artifactId>parent</artifactId><version>` + buildVersion + `</version></parent>`
	return map[string]string{
		"pom.xml": `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>
  <groupId>` + g + `</groupId><artifactId>parent</artifactId><version>` + buildVersion + `</version><packaging>pom</packaging>
  <modules><module>a</module><module>b</module></modules></project>`,
		"a/pom.xml": `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>` + parent + `
  <artifactId>a</artifactId></project>`,
		"b/pom.xml": `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>` + parent + `
  <artifactId>b</artifactId>
  <dependencies>
    <dependency><groupId>` + g + `</groupId><artifactId>a</artifactId><version>${project.version}</version></dependency>
  </dependencies></project>`,
	}
}

// A module of the repository's own Maven build that a registry had, and no
// registry has now: it is counted on its own line and is not a "not found"
// for the comparison, so an ecosystem whose only such answers are about the
// build's own modules is not warned about.
func TestLibyearOwnBuildModulesNotFoundAreNoRegistryWarn(t *testing.T) {
	g := "org.example." + strings.ReplaceAll(uniq(t, "ownonly"), "-", "")
	var gone atomic.Bool
	published := publishedModuleRegistry(g)
	f, logs := loggingWholeReplaceFixture(t, "ownonly", func(w http.ResponseWriter, r *http.Request) {
		if gone.Load() {
			http.NotFound(w, r)
			return
		}
		published(w, r)
	})
	f.writeClone(t, reactorOnlyClone(g, "1.0"))
	f.scan(t)
	if got := f.statuses(t); got[g+":a"] != model.LibyearResolved || len(got) != 1 {
		t.Fatalf("the first analysis: statuses %v, want the module resolved (a registry has it)", got)
	}

	gone.Store(true)
	forgetLibyearAnswers(t, "maven", g+":a")
	resetLog(logs)
	f.scan(t)
	if got := f.statuses(t); got[g+":a"] != model.LibyearBuiltInRepository {
		t.Fatalf("statuses %v, want the module built_in_repository", got)
	}
	if w := warnsAndErrors(t, logs); len(w) != 0 {
		t.Errorf("warned about a module of the build's own: %v", w)
	}
	if built := records(t, logs, libyearBuiltInRepositoryMsg); len(built) != 1 || built[0]["deps"] != float64(1) {
		t.Errorf("own-module INFO lines %v; want one, deps 1", built)
	}
	if infos := records(t, logs, libyearNotOnRegistriesMsg); len(infos) != 0 {
		t.Errorf("the module was counted on the not-found line: %v", infos)
	}
}

// The counts on the two INFO lines are the stored statuses, counted: the
// loop counts by the status each row is stored with, and has no second copy
// of the rule that decides it.
func TestLibyearInfoCountsAreTheStoredStatuses(t *testing.T) {
	g, ext := "org.example."+strings.ReplaceAll(uniq(t, "agree"), "-", ""), "org.other."+strings.ReplaceAll(uniq(t, "agreeext"), "-", "")
	f, logs := loggingWholeReplaceFixture(t, "agree", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	f.writeClone(t, reactorClone(g, "${project.version}", ext))
	f.scan(t)

	stored := map[string]int{}
	for _, status := range f.statuses(t) {
		stored[status]++
	}
	if len(stored) == 0 {
		t.Fatal("no rows were stored: the fixture moved")
	}
	logged := map[string]int{}
	for _, r := range records(t, logs, libyearBuiltInRepositoryMsg) {
		logged[model.LibyearBuiltInRepository] += int(r["deps"].(float64))
	}
	for _, r := range records(t, logs, libyearNotOnRegistriesMsg) {
		logged[model.LibyearNotOnRegistry] += int(r["deps"].(float64))
	}
	for _, r := range records(t, logs, libyearFailuresMsg) {
		t.Errorf("a registry that answers 404 for everything produced a failure line: %v", r)
	}
	for _, status := range []string{model.LibyearBuiltInRepository, model.LibyearNotOnRegistry} {
		if logged[status] != stored[status] {
			t.Errorf("%s: the INFO line counts %d, the stored rows are %d (stored %v, logged %v)", status, logged[status], stored[status], stored, logged)
		}
	}
	if stored[model.LibyearBuiltInRepository]+stored[model.LibyearNotOnRegistry] != 2 {
		t.Errorf("stored statuses %v; want the two rows of the fixture, each one of the two not-found statuses", stored)
	}
}

// A lookup that returns no row and no error said nothing: its row is stored
// lookup_failed, and it is counted on the failure WARN like every other
// lookup with no answer.
func TestLibyearALookupWithNoRowAndNoErrorIsCountedAsAFailure(t *testing.T) {
	name := uniq(t, "norow")
	f, logs := loggingWholeReplaceFixture(t, "norow", func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("the registry was asked for %s: the cached answer was not used", r.URL.Path)
		http.NotFound(w, r)
	})
	f.manifest(t, map[string]string{name: "1.0.0"})
	// What a caller waiting on another analysis's lookup of the same
	// dependency is handed when that lookup panics: no row, no error.
	dep := model.LibyearDep{Name: name, Version: "1.0.0", Manager: "npm"}
	libyearRowCache.put(libyearCacheKey(dep), nil, nil)
	f.scan(t)

	if got := f.statuses(t); got[name] != model.LibyearLookupFailed {
		t.Fatalf("statuses %v, want lookup_failed", got)
	}
	fails := records(t, logs, libyearFailuresMsg)
	if len(fails) != 1 || fails[0]["level"] != "WARN" || fails[0]["manager"] != "npm" || fails[0]["failed_deps"] != float64(1) {
		t.Fatalf("failure WARN lines %v; want one for npm, failed_deps 1", fails)
	}
	if s, _ := fails[0]["sample_error"].(string); !strings.Contains(s, "no row and no error") {
		t.Errorf("sample_error %q does not say what happened", s)
	}
}
