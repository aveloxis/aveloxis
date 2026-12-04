// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// phasesRepoID is the repository every unit test below runs the phases for.
const phasesRepoID int64 = 41

var (
	errPhasesAnalysis = errors.New("analysis failed (test)")
	errPhasesScan     = errors.New("scan failed (test)")
)

// recordedAttempt is one RecordInventoryAttempt call.
type recordedAttempt struct {
	repoID int64
	result string
}

// attemptRecorder is the coverage record's attempt writer, recording.
type attemptRecorder struct{ got []recordedAttempt }

func (a *attemptRecorder) RecordInventoryAttempt(_ context.Context, repoID int64, result string) error {
	a.got = append(a.got, recordedAttempt{repoID, result})
	return nil
}

// phasesHarness is an AnalysisPhases whose three phases are seams that
// record their order; hooks run inside a phase (to cancel, to fail).
type phasesHarness struct {
	p        *AnalysisPhases
	calls    []string
	attempts *attemptRecorder

	analysisResult *AnalysisResult
	analysisErr    error
	scanResult     *VulnerabilityResult
	scanErr        error
	during         map[string]func()
}

// newPhasesHarness builds the harness; withClone lays down what
// HasBareClone looks for under the phases' clone directory.
func newPhasesHarness(t *testing.T, withClone bool) *phasesHarness {
	t.Helper()
	cloneDir := t.TempDir()
	if withClone {
		bare := BareClonePath(cloneDir, phasesRepoID)
		if err := os.MkdirAll(bare, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(bare, "HEAD"), []byte("ref: refs/heads/main\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cc := config.DefaultConfig().Collection
	cc.RepoCloneDir = cloneDir
	h := &phasesHarness{
		attempts:       &attemptRecorder{},
		analysisResult: &AnalysisResult{Dependencies: 3},
		scanResult:     &VulnerabilityResult{VulnsFound: 2},
		during:         map[string]func(){},
	}
	h.p = NewAnalysisPhases(nil, slog.New(slog.NewTextHandler(io.Discard, nil)), &cc, nil, nil)
	h.p.attempts = h.attempts
	enter := func(name string) {
		h.calls = append(h.calls, name)
		if f := h.during[name]; f != nil {
			f()
		}
	}
	h.p.analyzeFn = func(_ context.Context, repoID int64) (*AnalysisResult, error) {
		enter("analyze")
		if repoID != phasesRepoID {
			t.Errorf("analyze got repository %d, want %d", repoID, phasesRepoID)
		}
		return h.analysisResult, h.analysisErr
	}
	h.p.sbomsFn = func(_ context.Context, repoID int64) {
		enter("sboms")
		if repoID != phasesRepoID {
			t.Errorf("sboms got repository %d, want %d", repoID, phasesRepoID)
		}
	}
	h.p.scanFn = func(_ context.Context, repoID int64) (*VulnerabilityResult, error) {
		enter("scan")
		if repoID != phasesRepoID {
			t.Errorf("scan got repository %d, want %d", repoID, phasesRepoID)
		}
		return h.scanResult, h.scanErr
	}
	return h
}

// RunAll is the scheduler's order with nothing in between: analysis, SBOMs,
// vulnerability scan; each phase's results come back to the caller.
func TestRunAllRunsTheThreePhasesInTheSchedulersOrder(t *testing.T) {
	h := newPhasesHarness(t, true)
	out := h.p.RunAll(context.Background(), phasesRepoID)
	if want := []string{"analyze", "sboms", "scan"}; !reflect.DeepEqual(h.calls, want) {
		t.Fatalf("phases ran as %v, want %v", h.calls, want)
	}
	if out.Analysis != h.analysisResult || out.AnalysisErr != nil || out.Scan != h.scanResult || out.ScanErr != nil {
		t.Errorf("RunAll = %+v; want the analysis and scan results handed back with no errors", out)
	}
	if out.Interrupted || out.SkippedNoClone {
		t.Errorf("RunAll = %+v; a complete run with a clone is neither interrupted nor skipped", out)
	}
	if len(h.attempts.got) != 0 {
		t.Errorf("a run with a clone recorded a skip: %v", h.attempts.got)
	}
}

// A context cancelled before, or inside, a phase ends the run before the
// next phase starts, and the run says it was interrupted (the scheduler's
// between-phase guards).
func TestRunAllStopsBetweenPhasesOnACancelledContext(t *testing.T) {
	for _, tc := range []struct {
		cancelIn string
		want     []string
	}{
		{"", nil},
		{"analyze", []string{"analyze"}},
		{"sboms", []string{"analyze", "sboms"}},
		{"scan", []string{"analyze", "sboms", "scan"}},
	} {
		t.Run("cancelled in "+tc.cancelIn, func(t *testing.T) {
			h := newPhasesHarness(t, true)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.cancelIn == "" {
				cancel()
			} else {
				h.during[tc.cancelIn] = cancel
			}
			out := h.p.RunAll(ctx, phasesRepoID)
			if !reflect.DeepEqual(h.calls, tc.want) {
				t.Errorf("phases ran as %v, want %v", h.calls, tc.want)
			}
			if !out.Interrupted {
				t.Error("a run cut short by its context must report Interrupted")
			}
			if len(h.attempts.got) != 0 {
				t.Errorf("a shutdown recorded an attempt: %v", h.attempts.got)
			}
		})
	}
}

// The scheduler logs a failed analysis and a failed scan and carries on:
// neither stops the phases after it. RunAll hands each error back.
func TestRunAllAFailedPhaseDoesNotStopTheLaterOnes(t *testing.T) {
	h := newPhasesHarness(t, true)
	h.analysisErr, h.scanErr = errPhasesAnalysis, errPhasesScan
	out := h.p.RunAll(context.Background(), phasesRepoID)
	if want := []string{"analyze", "sboms", "scan"}; !reflect.DeepEqual(h.calls, want) {
		t.Fatalf("phases ran as %v, want %v (a failed analysis must not stop SBOMs or the scan)", h.calls, want)
	}
	if !errors.Is(out.AnalysisErr, errPhasesAnalysis) || !errors.Is(out.ScanErr, errPhasesScan) {
		t.Errorf("RunAll errors = (%v, %v); want each phase's own error", out.AnalysisErr, out.ScanErr)
	}
	if out.Interrupted {
		t.Error("a failed phase is not an interruption")
	}
}

// No bare clone (the facade could not fetch the repository): the analysis is
// not entered, the skip goes to the coverage record through the analysis's
// one attempt writer, and SBOMs and the scan still run, as in the
// scheduler's job.
func TestRunAllSkipsAnalysisWithoutABareCloneAndRunsTheRest(t *testing.T) {
	h := newPhasesHarness(t, false)
	out := h.p.RunAll(context.Background(), phasesRepoID)
	if want := []string{"sboms", "scan"}; !reflect.DeepEqual(h.calls, want) {
		t.Fatalf("phases ran as %v, want %v", h.calls, want)
	}
	if !out.SkippedNoClone || out.Analysis != nil || out.AnalysisErr != nil {
		t.Errorf("RunAll = %+v; want SkippedNoClone and no analysis result or error", out)
	}
	want := []recordedAttempt{{phasesRepoID, model.InventoryAttemptCloneUnavailable}}
	if !reflect.DeepEqual(h.attempts.got, want) {
		t.Errorf("recorded attempts = %v, want %v", h.attempts.got, want)
	}
	if out.Scan != h.scanResult {
		t.Error("the scan's result must come back when the analysis was skipped")
	}
}

// loadCollectionJSON loads a config file whose collection block is body.
func loadCollectionJSON(t *testing.T, body string) *config.Config {
	t.Helper()
	path := filepath.Join(t.TempDir(), "aveloxis.json")
	if err := os.WriteFile(path, []byte(`{"collection": {`+body+`}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	return cfg
}

// SR-10: each analysis knob from its JSON value to the field the analysis
// collector receives (and, for the transitive knob, the scan's flag too),
// through the one constructor.
func TestAnalysisKnobsReachTheAnalysisCollectorFromJSON(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	type got struct{ transitiveLockfiles, scanTransitive, devBuild, actions bool }
	for _, tc := range []struct {
		name, json string
		want       got
	}{
		{"absent: the defaults", ``, got{transitiveLockfiles: true, scanTransitive: true}},
		{"vuln_scan_transitive false", `"vuln_scan_transitive": false`, got{}},
		{"vuln_scan_transitive true", `"vuln_scan_transitive": true`, got{transitiveLockfiles: true, scanTransitive: true}},
		{"dev_build_deps true", `"dev_build_deps": true`, got{transitiveLockfiles: true, scanTransitive: true, devBuild: true}},
		{"dev_build_deps false", `"dev_build_deps": false`, got{transitiveLockfiles: true, scanTransitive: true}},
		{"github_actions_deps true", `"github_actions_deps": true`, got{transitiveLockfiles: true, scanTransitive: true, actions: true}},
		{"github_actions_deps false", `"github_actions_deps": false`, got{transitiveLockfiles: true, scanTransitive: true}},
		{"all three set against their defaults", `"vuln_scan_transitive": false, "dev_build_deps": true, "github_actions_deps": true`,
			got{devBuild: true, actions: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := loadCollectionJSON(t, tc.json)
			p := NewAnalysisPhases(nil, logger, &cfg.Collection, nil, nil)
			ac := p.newCollector()
			if g := (got{ac.TransitiveLockfiles, p.ScanTransitive, ac.DevBuildDeps, ac.GitHubActionsDeps}); g != tc.want {
				t.Errorf("the analysis collector and the scan received %+v, want %+v", g, tc.want)
			}
		})
	}
}

// The rest of what the constructor hands the analysis collector: the clone
// directory from collection.repo_clone_dir, the keyed GitHub client (a nil
// client stays a nil INTERFACE: a typed nil would read as a client and
// panic on the first lookup), the OSV cache, and RetainClone, which is off
// unless the caller turns it on.
func TestAnalysisPhasesHandTheCollectorTheRestOfItsSettings(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	cfg := loadCollectionJSON(t, `"repo_clone_dir": "/var/tmp/phases-clones"`)
	cache := NewOSVCache()

	p := NewAnalysisPhases(nil, logger, &cfg.Collection, nil, cache)
	ac := p.newCollector()
	if ac.bareDir != "/var/tmp/phases-clones" || p.CloneDir != ac.bareDir {
		t.Errorf("clone dir = %q (collector %q), want collection.repo_clone_dir", p.CloneDir, ac.bareDir)
	}
	if ac.GitHubAPI != nil {
		t.Error("without a GitHub client the collector's GitHubAPI must be a nil interface")
	}
	if ac.RetainClone {
		t.Error("RetainClone must be off unless the caller sets it: a caller that never reads the clone would leave it behind")
	}
	if p.OSVCache != cache {
		t.Error("the OSV cache handed to the constructor must be the scan's")
	}
	if ac.logger != logger {
		t.Error("the collector must log through the phases' logger")
	}

	client := platform.NewHTTPClient("https://api.github.invalid", nil, logger, platform.AuthGitHub)
	p = NewAnalysisPhases(nil, logger, &cfg.Collection, client, nil)
	p.RetainClone = true
	ac = p.newCollector()
	if ac.GitHubAPI != githubAPIGetter(client) {
		t.Error("the keyed GitHub client must reach the collector's GitHubAPI")
	}
	if !ac.RetainClone {
		t.Error("RetainClone set on the phases must reach the collector")
	}
}

// Each method is a thin call of what the scheduler called before the phases
// had one owner; the settings each call carries are the owner's fields.
func TestAnalysisPhaseMethodsCallThePhasesWithTheOwnersSettings(t *testing.T) {
	for sig, needle := range map[string]string{
		"func (p *AnalysisPhases) Analyze(": "p.newCollector().AnalyzeRepo(ctx, repoID)",
		"func (p *AnalysisPhases) SBOMs(":   "GenerateAndStoreSBOMs(ctx, p.Store, repoID, p.Logger)",
		"func (p *AnalysisPhases) Scan(":    "ScanVulnerabilities(ctx, p.Store, repoID, p.Logger, p.OSVCache, p.ScanTransitive)",
	} {
		body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", sig))
		if !strings.Contains(body, needle) {
			t.Errorf("%s must call %s", sig, needle)
		}
	}
	ctor := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func NewAnalysisPhases("))
	if n := strings.Count(ctor, "cc.VulnScanTransitiveValue()"); n == 0 {
		t.Error("NewAnalysisPhases must read the transitive knob through its accessor (the one default layer)")
	}
}

// `collect --analysis` leaves nothing in the temporary directory: with
// RetainClone off (the constructor's default) the analysis removes its full
// clone when it ends; with it on (the scheduler) the clone is the caller's.
func TestAnalyzeLeavesNoTemporaryCloneUnlessRetained(t *testing.T) {
	f := newWholeReplaceFixture(t, "phasestemp", func(http.ResponseWriter, *http.Request) {})
	cloneDir := t.TempDir()
	bare := BareClonePath(cloneDir, f.repoID)
	if out, err := exec.Command("git", "init", "--bare", "--quiet", bare).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v: %s", err, out)
	}
	cc := config.DefaultConfig().Collection
	cc.RepoCloneDir = cloneDir

	p := NewAnalysisPhases(f.store, f.ac.logger, &cc, nil, nil)
	p.tempDir = t.TempDir()
	res, err := p.Analyze(context.Background(), f.repoID)
	if err != nil {
		t.Fatalf("Analyze: %v", err)
	}
	if res.ClonePath != "" {
		t.Errorf("ClonePath = %q; an analysis that does not retain its clone hands none back", res.ClonePath)
	}
	if left, err := os.ReadDir(p.tempDir); err != nil || len(left) != 0 {
		t.Errorf("the temporary directory holds %d entries after the analysis (err %v), want none", len(left), err)
	}

	p.RetainClone = true
	res, err = p.Analyze(context.Background(), f.repoID)
	if err != nil {
		t.Fatalf("Analyze (retained): %v", err)
	}
	if _, statErr := os.Stat(res.ClonePath); res.ClonePath == "" || statErr != nil {
		t.Errorf("a retained clone must be handed back and exist: path %q, stat %v", res.ClonePath, statErr)
	}
}

// A clone that fails leaves nothing behind when the clone was to be
// retained (0.29.282). The caller removes a retained clone it is handed
// (the scheduler's scorecard phase); on a failed clone it is handed none,
// and what git had written stayed in the temporary directory. git removes
// its own target when it fails by itself, not when it is killed, which is
// what a stop during the clone does; the stand-in below fails after
// writing, as a killed git leaves things.
func TestAFailedRetainedCloneLeavesNothingBehind(t *testing.T) {
	f := newWholeReplaceFixture(t, "phasesfail", func(http.ResponseWriter, *http.Request) {})
	cloneDir := t.TempDir()
	bare := BareClonePath(cloneDir, f.repoID)
	if out, err := exec.Command("git", "init", "--bare", "--quiet", bare).CombinedOutput(); err != nil {
		t.Fatalf("git init --bare: %v: %s", err, out)
	}
	bin := t.TempDir()
	// "git clone <bare> <workdir>": writes into the work directory, fails.
	reached := filepath.Join(bin, "reached")
	script := "#!/bin/sh\necho x >> \"" + reached + "\"\nmkdir -p \"$3/.git\" && echo partial > \"$3/.git/HEAD\"\nexit 1\n"
	if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	cc := config.DefaultConfig().Collection
	cc.RepoCloneDir = cloneDir
	for _, retain := range []bool{true, false} {
		p := NewAnalysisPhases(f.store, f.ac.logger, &cc, nil, nil)
		p.tempDir = t.TempDir()
		p.RetainClone = retain
		res, err := p.Analyze(context.Background(), f.repoID)
		if err == nil {
			t.Fatalf("retain=%v: premise: the stand-in git fails, and Analyze returned no error", retain)
		}
		// The failure must be the CLONE's: an earlier exit leaves the
		// temporary directory empty for another reason.
		if calls, rerr := os.ReadFile(reached); rerr != nil || len(calls) == 0 {
			t.Fatalf("retain=%v: premise: the stand-in git was never run (%v), so the failure (%v) is not the clone's", retain, rerr, err)
		}
		if rerr := os.Remove(reached); rerr != nil {
			t.Fatal(rerr)
		}
		if res != nil && res.ClonePath != "" {
			t.Errorf("retain=%v: a failed clone handed back the path %q", retain, res.ClonePath)
		}
		if left, rerr := os.ReadDir(p.tempDir); rerr != nil || len(left) != 0 {
			t.Errorf("retain=%v: the temporary directory holds %d entries after a failed clone (err %v), want none", retain, len(left), rerr)
		}
	}
}
