// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// The decisions behind the libyear phase's log lines, without a database:
// which line counts a dependency its registry gave no row for, and when the
// "not found" answers of an analysis mean a registry stopped answering
// (the phase itself is driven in
// libyear_registry_stopped_answering_integration_test.go).

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The line a dependency is counted on follows the status its row is stored
// with. One status needs the error too: not_on_registry from a forge's
// definitive answer (SwiftPM) keeps the WARN.
func TestLibyearMissLineOf(t *testing.T) {
	notFound := &registryStatusError{url: "u", status: http.StatusNotFound}
	forge := fmt.Errorf("release lookup: %w", platform.ErrNotFound)
	for _, c := range []struct {
		name   string
		status string
		err    error
		want   libyearMissLine
	}{
		{"a module of the build no registry has", model.LibyearBuiltInRepository, notFound, libyearMissBuiltInRepository},
		{"a registry's not found", model.LibyearNotOnRegistry, notFound, libyearMissNotOnRegistries},
		{"gone is the same answer", model.LibyearNotOnRegistry, &registryStatusError{url: "u", status: http.StatusGone}, libyearMissNotOnRegistries},
		{"a forge's definitive answer keeps the WARN", model.LibyearNotOnRegistry, forge, libyearMissFailed},
		{"a coordinate that cannot be asked", model.LibyearCannotBeAsked, fmt.Errorf("x: %w", errRegistryCannotBeAsked), libyearMissFailed},
		{"a server error", model.LibyearLookupFailed, &registryStatusError{url: "u", status: http.StatusBadGateway}, libyearMissFailed},
		{"no row and no error", model.LibyearLookupFailed, nil, libyearMissFailed},
		// The status decides, not a second reading of the error: a "not
		// found" whose row is stored as a failed lookup is a failure.
		{"a not found stored as a failed lookup", model.LibyearLookupFailed, notFound, libyearMissFailed},
	} {
		if got := libyearMissLineOf(c.status, c.err); got != c.want {
			t.Errorf("%s: libyearMissLineOf(%q, %v) = %d, want %d", c.name, c.status, c.err, got, c.want)
		}
	}

	// With the status libyearStatus gives: a module of the build and any
	// other dependency, both answered 404.
	module := model.LibyearDep{Name: "org.example:a", Version: "1.0-SNAPSHOT", Manager: "maven", ReactorVersion: "1.0-SNAPSHOT"}
	other := model.LibyearDep{Name: "org.other:lib", Version: "1.0", Manager: "maven"}
	if got := libyearMissLineOf(libyearStatus(module, nil, notFound), notFound); got != libyearMissBuiltInRepository {
		t.Errorf("a module of the build, not found: line %d, want the own-build line", got)
	}
	if got := libyearMissLineOf(libyearStatus(other, nil, notFound), notFound); got != libyearMissNotOnRegistries {
		t.Errorf("another dependency, not found: line %d, want the not-found line", got)
	}
}

// The loop has no copy of the rules libyearStatus and libyearMissLineOf
// hold: it asks them.
func TestTheLibyearLoopCountsByTheStoredStatus(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func (ac *AnalysisCollector) scanLibyear("))
	if !strings.Contains(body, "libyearMissLineOf(status, err)") {
		t.Error("scanLibyear must count a dependency with no registry row through libyearMissLineOf(status, err)")
	}
	for _, own := range []string{"BuiltByTheRepository(", "registryAnsweredNotFound(", "isDefinitiveRegistryMiss("} {
		if strings.Contains(body, own) {
			t.Errorf("scanLibyear spells %s itself: that rule is libyearStatus's and libyearMissLineOf's, and a second copy can disagree with the stored status", own)
		}
	}
}

func notFoundErr(name string) error {
	return &registryStatusError{url: "https://registry.example/" + name, status: http.StatusNotFound}
}

// cycleOf builds one analysis's answers: the lookups answered with a
// package per manager, and the names answered "not found".
func cycleOf(withPackage map[string]int, notFound map[string][]string) *libyearCycleAnswers {
	c := newLibyearCycleAnswers()
	for manager, n := range withPackage {
		for i := 0; i < n; i++ {
			c.answeredWithPackage(manager)
		}
	}
	for manager, names := range notFound {
		for _, name := range names {
			c.answeredNotFound(manager, name, notFoundErr(name))
		}
	}
	return c
}

// A manager is compared with the stored inventory only when no lookup of
// it was answered with a package and at least one was answered "not found".
func TestLibyearCycleCandidates(t *testing.T) {
	// Many times: the answers are kept in maps, and the order must not be
	// the order a map happens to give.
	for i := 0; i < 64; i++ {
		c := cycleOf(
			map[string]int{"npm": 1, "cargo": 3},
			map[string][]string{"npm": {"a"}, "pypi": {"z", "y"}, "maven": {"g:a"}, "hex": {"h"}},
		)
		if got, want := c.candidates(), []string{"hex", "maven", "pypi"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("candidates = %v, want %v (in name order; npm had an answer, cargo had no not-found)", got, want)
		}
	}
	if got := newLibyearCycleAnswers().candidates(); len(got) != 0 {
		t.Errorf("an analysis with no lookups has candidates %v", got)
	}
}

// The sample is the first by name of the dependencies whose answer changed,
// whatever order the lookups ran in, and it carries that dependency's own
// answer.
func TestLibyearStoppedAnsweringSampleIsTheFirstByName(t *testing.T) {
	for i := 0; i < 64; i++ {
		got := cycleOf(nil, map[string][]string{"npm": {"c", "never", "a", "b"}}).
			stoppedAnswering(map[string][]string{"npm": {"b", "c", "a"}})
		want := []libyearStoppedAnswering{{manager: "npm", answeredBefore: 3, sampleDep: "a", sampleErr: notFoundErr("a")}}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("stoppedAnswering:\n got %+v\nwant %+v", got, want)
		}
	}
}

func TestLibyearRegistriesThatStoppedAnswering(t *testing.T) {
	for _, c := range []struct {
		name   string
		cycle  *libyearCycleAnswers
		stored map[string][]string
		want   []libyearStoppedAnswering
	}{
		{
			name:   "every dependency was answered for before",
			cycle:  cycleOf(nil, map[string][]string{"npm": {"b", "a"}}),
			stored: map[string][]string{"npm": {"a", "b", "c"}},
			want:   []libyearStoppedAnswering{{manager: "npm", answeredBefore: 2, sampleDep: "a", sampleErr: notFoundErr("a")}},
		},
		{
			name:   "no stored answer: packages that were never on the registry",
			cycle:  cycleOf(nil, map[string][]string{"pypi": {"internal-one", "internal-two"}}),
			stored: map[string][]string{},
		},
		{
			name:   "a lookup was answered with a package",
			cycle:  cycleOf(map[string]int{"npm": 1}, map[string][]string{"npm": {"a"}}),
			stored: map[string][]string{"npm": {"a"}},
		},
		{
			// The stored answers are of other dependencies (one was
			// replaced by a private package): nothing the registry
			// answered for changed its answer.
			name:   "the stored answers are of other dependencies",
			cycle:  cycleOf(nil, map[string][]string{"npm": {"new-private"}}),
			stored: map[string][]string{"npm": {"old-public"}},
		},
		{
			name:   "one of several was answered for before",
			cycle:  cycleOf(nil, map[string][]string{"maven": {"org.x:private", "org.x:public"}}),
			stored: map[string][]string{"maven": {"org.x:public"}},
			want:   []libyearStoppedAnswering{{manager: "maven", answeredBefore: 1, sampleDep: "org.x:public", sampleErr: notFoundErr("org.x:public")}},
		},
		{
			name:   "two ecosystems, one stopped",
			cycle:  cycleOf(map[string]int{"pypi": 2}, map[string][]string{"npm": {"a"}, "pypi": {"p"}}),
			stored: map[string][]string{"npm": {"a"}, "pypi": {"p"}},
			want:   []libyearStoppedAnswering{{manager: "npm", answeredBefore: 1, sampleDep: "a", sampleErr: notFoundErr("a")}},
		},
		{
			name:   "two ecosystems stopped, in name order",
			cycle:  cycleOf(nil, map[string][]string{"pypi": {"p"}, "npm": {"a"}}),
			stored: map[string][]string{"npm": {"a"}, "pypi": {"p"}},
			want: []libyearStoppedAnswering{
				{manager: "npm", answeredBefore: 1, sampleDep: "a", sampleErr: notFoundErr("a")},
				{manager: "pypi", answeredBefore: 1, sampleDep: "p", sampleErr: notFoundErr("p")},
			},
		},
		{
			// A name is compared within its own manager.
			name:   "the same name under another manager",
			cycle:  cycleOf(nil, map[string][]string{"npm": {"requests"}}),
			stored: map[string][]string{"pypi": {"requests"}},
		},
		{
			// Counted as the INFO line counts: once for each manifest that
			// declares it.
			name:   "a dependency declared twice is counted twice",
			cycle:  cycleOf(nil, map[string][]string{"npm": {"a", "a"}}),
			stored: map[string][]string{"npm": {"a"}},
			want:   []libyearStoppedAnswering{{manager: "npm", answeredBefore: 2, sampleDep: "a", sampleErr: notFoundErr("a")}},
		},
		{
			// Three manifests declare the same two names, and one of them a
			// private package: the count is of declarations, so it can be
			// read against the INFO line's count (seven here) as "six of
			// the seven had been answered for".
			name:   "a monorepo: every declaration of a name answered for before",
			cycle:  cycleOf(nil, map[string][]string{"npm": {"x", "y", "x", "private", "y", "x", "y"}}),
			stored: map[string][]string{"npm": {"y", "x"}},
			want:   []libyearStoppedAnswering{{manager: "npm", answeredBefore: 6, sampleDep: "x", sampleErr: notFoundErr("x")}},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			got := c.cycle.stoppedAnswering(c.stored)
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("stoppedAnswering:\n got %+v\nwant %+v", got, c.want)
			}
		})
	}
}

// A name is compared with the stored inventory exactly, byte for byte. The
// registries do not agree on what makes two names one (PyPI folds case and
// separators, Maven and npm do not), and the stored name is the declared
// one, so any folding here would be a second rule of its own. Exact is the
// safe side: a name whose spelling changed between two analyses is not
// warned about (a missed warning), where folding could warn about a
// dependency no registry had ever answered for (a false one).
func TestLibyearStoppedAnsweringComparesNamesExactly(t *testing.T) {
	for _, c := range []struct{ name, now, stored string }{
		{"case", "Pkg-One", "pkg-one"},
		{"case, the other way", "pkg-one", "Pkg-One"},
		{"separators", "pkg_one", "pkg-one"},
		{"a longer name", "pkg-one-extra", "pkg-one"},
	} {
		got := cycleOf(nil, map[string][]string{"pypi": {c.now}}).stoppedAnswering(map[string][]string{"pypi": {c.stored}})
		if got != nil {
			t.Errorf("%s: %q answered not found was matched with the stored %q: %+v", c.name, c.now, c.stored, got)
		}
	}
	// The same bytes do match.
	if got := cycleOf(nil, map[string][]string{"pypi": {"Pkg-One"}}).stoppedAnswering(map[string][]string{"pypi": {"Pkg-One"}}); len(got) != 1 {
		t.Errorf("the same name was not matched: %+v", got)
	}
}

// The first answer about a name is the one kept as its sample, whichever
// manifest's declaration is looked up later.
func TestLibyearCycleKeepsTheFirstAnswerAboutAName(t *testing.T) {
	c := newLibyearCycleAnswers()
	first, second := notFoundErr("first"), notFoundErr("second")
	c.answeredNotFound("npm", "a", first)
	c.answeredNotFound("npm", "a", second)
	got := c.stoppedAnswering(map[string][]string{"npm": {"a"}})
	if len(got) != 1 || got[0].sampleErr != error(first) || got[0].answeredBefore != 2 {
		t.Errorf("got %+v; want the first answer as the sample, counted twice", got)
	}
}

// storedAnswersFake is the stored inventory's reader.
type storedAnswersFake struct {
	names map[string][]string
	err   error
	asked [][]string
}

func (r *storedAnswersFake) RepoLibyearNamesARegistryAnswered(_ context.Context, _ int64, managers []string) (map[string][]string, error) {
	r.asked = append(r.asked, append([]string(nil), managers...))
	return r.names, r.err
}

func loggingAnalysisCollector(stored libyearStoredAnswers) (*AnalysisCollector, *lockedBuffer) {
	logs := &lockedBuffer{}
	return &AnalysisCollector{
		logger:        slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		libyearStored: stored,
	}, logs
}

// The stored inventory is read only when an ecosystem is a candidate, and
// only for the candidates.
func TestRegistriesThatStoppedAnsweringReadsOnlyForCandidates(t *testing.T) {
	reader := &storedAnswersFake{names: map[string][]string{"npm": {"a"}}}
	ac, logs := loggingAnalysisCollector(reader)

	if got := ac.registriesThatStoppedAnswering(context.Background(), 7, cycleOf(map[string]int{"npm": 2}, map[string][]string{"npm": {"a"}})); got != nil {
		t.Errorf("an analysis with an answered lookup: %+v, want nothing", got)
	}
	if got := ac.registriesThatStoppedAnswering(context.Background(), 7, cycleOf(map[string]int{"npm": 2}, nil)); got != nil {
		t.Errorf("an analysis with no not-found answer: %+v, want nothing", got)
	}
	if len(reader.asked) != 0 {
		t.Fatalf("the stored inventory was read %v with no candidate", reader.asked)
	}

	got := ac.registriesThatStoppedAnswering(context.Background(), 7, cycleOf(map[string]int{"cargo": 1}, map[string][]string{"npm": {"a"}, "cargo": {"c"}}))
	if want := []libyearStoppedAnswering{{manager: "npm", answeredBefore: 1, sampleDep: "a", sampleErr: notFoundErr("a")}}; !reflect.DeepEqual(got, want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
	if want := [][]string{{"npm"}}; !reflect.DeepEqual(reader.asked, want) {
		t.Errorf("the stored inventory was asked for %v, want %v", reader.asked, want)
	}
	if logs.String() != "" {
		t.Errorf("the comparison itself logged: %s", logs.String())
	}
}

// A failed read is not "no stored answers": it is logged, and no claim is
// made.
func TestRegistriesThatStoppedAnsweringMakesNoClaimOnAReadError(t *testing.T) {
	// The fake hands back names beside its error, as no real reader does: a
	// caller that went on to compare would make a claim.
	reader := &storedAnswersFake{names: map[string][]string{"npm": {"a"}}, err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}}
	ac, logs := loggingAnalysisCollector(reader)
	if got := ac.registriesThatStoppedAnswering(context.Background(), 7, cycleOf(nil, map[string][]string{"npm": {"a"}})); got != nil {
		t.Errorf("a claim on a failed read: %+v", got)
	}
	unread := records(t, logs, libyearStoredUnreadMsg)
	if len(unread) != 1 {
		t.Fatalf("lines for the failed read = %d, want 1; the log:\n%s", len(unread), logs.String())
	}
	if s, _ := unread[0]["error"].(string); unread[0]["level"] != "WARN" || unread[0]["repo_id"] != float64(7) || s != "read tcp: connection reset by peer" {
		t.Errorf("record %v; want level WARN, repo_id 7 and the read's error", unread[0])
	}
	if managers, _ := unread[0]["managers"].([]any); len(managers) != 1 || managers[0] != "npm" {
		t.Errorf("record %v; want the managers that were not compared", unread[0])
	}
}

// A stop is not a failed read: nothing is logged, and no claim is made.
func TestRegistriesThatStoppedAnsweringIsSilentOnAStop(t *testing.T) {
	reader := &storedAnswersFake{names: map[string][]string{"npm": {"a"}}, err: fmt.Errorf("names a registry answered for: %w", context.Canceled)}
	ac, logs := loggingAnalysisCollector(reader)
	if got := ac.registriesThatStoppedAnswering(context.Background(), 7, cycleOf(nil, map[string][]string{"npm": {"a"}})); got != nil {
		t.Errorf("a claim on a stop: %+v", got)
	}
	if logs.String() != "" {
		t.Errorf("a stop was logged: %s", logs.String())
	}

	// A stop can end the read with an error that does not name it (a
	// connection closed under the query). With the analysis stopped, that is
	// not a failed read either.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	reader = &storedAnswersFake{names: map[string][]string{"npm": {"a"}}, err: &net.OpError{Op: "read", Net: "tcp", Err: syscall.ECONNRESET}}
	ac, logs = loggingAnalysisCollector(reader)
	if got := ac.registriesThatStoppedAnswering(ctx, 7, cycleOf(nil, map[string][]string{"npm": {"a"}})); got != nil {
		t.Errorf("a claim on a read that failed during a stop: %+v", got)
	}
	if logs.String() != "" {
		t.Errorf("a read that failed during a stop was logged: %s", logs.String())
	}
}
