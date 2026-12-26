// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
	"gopkg.in/yaml.v3"
)

// perPushTests are the full-form tests test.yml's non-race step must run on
// every push and pull request: the Gradle reader's scaling guard, the two
// cheap full-form cost tests of the Gemfile reader, and the tests whose
// absolute wall-clock limits are judged only without the race detector
// (0.29.332; the six hostile-document tests of the pom and .NET text
// readers since 0.30.4). Named by the functions themselves, as fullFormTests are, so a
// rename breaks this build. The step may run more full-form tests, never
// fewer (the whole-branch review of 0.29.315 to 0.29.332, round 16: only the
// first name was required, and the step with 0.29.332's three names removed
// passed both guard tests).
var perPushTests = []func(*testing.T){
	TestGradleHostileFamiliesScaleLinearly,
	TestAGemfileLineOfManyStatementsIsReadInLinearTime,
	TestAStatementThatDoesNotEndIsNotReadAgainForEveryLineOfIt,
	TestCustomBuildFileRoundSeven,
	TestCustomBuildFileRoundThirteen,
	TestCustomBuildFileRoundTwentyThree,
	TestWB6X1IncludeBuildAccessorsAreLinearAndCharged,
	TestWB6VScansAreLinear,
	TestABundleGivenToAPluginAliasStaysInsideTheChildsLimits,
	TestTheOpaqueReachIsBoundedInWork,
	TestStripXMLCommentsReadsAHostileDocumentOnce,
	TestTheTextReaderReadsAHostileDocumentOnce,
	TestTheRowScanReadsAHostileDocumentOnce,
	TestPomOwnCoordinatesReadsAHostileDocumentToItsEnd,
	TestTheDotNetReadersReadAHostileDocumentOnce,
	TestTheDotNetProjectReaderReadsAHostileDocumentOnce,
	// Weekly only until 0.30.4. Under the detector it leaves its slowest
	// probes out (gradleProbesNotRunUnderTheDetector), so every probe is
	// judged here on every push.
	TestTheGradleEvaluatorStaysInsideTheChildsLimits,
}

// TestTheFullFormGuardRunsOnEveryPush pins test.yml's step that runs
// TestGradleHostileFamiliesScaleLinearly without the race detector (the
// whole-branch review of 0.29.315 to 0.29.327, round 9, C9-2: the guard
// judges wall time only without it, every other step of the job runs this
// package under it, and the reverted X-1 and Q7-1 passed all its families
// there; only the weekly manifest-speed job judged their time). The rules
// are fullFormGuardFindings's.
func TestTheFullFormGuardRunsOnEveryPush(t *testing.T) {
	findings, fatal := fullFormGuardFindings(srctest.Read(t, ".github/workflows/test.yml"), fullFormTestNames(), testNames(perPushTests))
	for _, f := range findings {
		t.Error(f)
	}
	if fatal {
		t.FailNow()
	}
}

// fullFormGuardFindings says what is wrong with src, a test.yml, for the
// full-form guard. The test job of a workflow that runs on every push and
// on pull requests has exactly one go test step for this package that
// selects tests by name: its whole command is go test -count=1 over an
// anchored list of full-form tests (full, so a renamed test fails here),
// every test of required (perPushTests) among them, with no -race; no if, continue-on-error, env,
// shell or working-directory on it; no env on the job or the workflow,
// and no step of the job that can switch the detector on for a later one
// (GOFLAGS, go env -w, a line appended to $GITHUB_ENV). Nothing else may
// narrow when the job runs or change how its steps run (the whole-branch
// review of 0.29.315 to 0.29.328, round 10, C10-3: a paths-ignore on push
// stopped the job for a change to the reader, and a container's env or a
// defaults shell changed every step, and each passed): push names its
// branches, ['**'], and nothing else; pull_request names its branches and
// nothing else (no paths, paths-ignore, branches-ignore, tags or types);
// no container, services or defaults on the job, and no defaults on the
// workflow. fatal: the step could not be judged at all.
func fullFormGuardFindings(src string, full, required []string) (findings []string, fatal bool) {
	type step struct {
		Name             string `yaml:"name"`
		Run              string `yaml:"run"`
		Env              any    `yaml:"env"`
		If               any    `yaml:"if"`
		ContinueOnError  any    `yaml:"continue-on-error"`
		Shell            any    `yaml:"shell"`
		WorkingDirectory any    `yaml:"working-directory"`
	}
	var wf struct {
		On struct {
			Push        map[string]any `yaml:"push"`
			PullRequest map[string]any `yaml:"pull_request"`
		} `yaml:"on"`
		Env      any `yaml:"env"`
		Defaults any `yaml:"defaults"`
		Jobs     map[string]struct {
			Env             any    `yaml:"env"`
			If              any    `yaml:"if"`
			ContinueOnError any    `yaml:"continue-on-error"`
			Container       any    `yaml:"container"`
			Services        any    `yaml:"services"`
			Defaults        any    `yaml:"defaults"`
			Steps           []step `yaml:"steps"`
		} `yaml:"jobs"`
	}
	add := func(format string, a ...any) { findings = append(findings, fmt.Sprintf(format, a...)) }
	if err := yaml.Unmarshal([]byte(src), &wf); err != nil {
		add("test.yml does not parse: %v", err)
		return findings, true
	}
	var branches []string
	if b, ok := wf.On.Push["branches"].([]any); ok {
		for _, x := range b {
			s, _ := x.(string)
			branches = append(branches, s)
		}
	}
	if !slices.Equal(branches, []string{"**"}) || wf.On.PullRequest == nil {
		add("test.yml must run on a push to every branch and on pull requests (push branches %v, pull_request %v)", wf.On.Push["branches"], wf.On.PullRequest)
	}
	for _, ev := range []struct {
		name string
		keys map[string]any
	}{{"push", wf.On.Push}, {"pull_request", wf.On.PullRequest}} {
		for k := range ev.keys {
			if k != "branches" {
				add("test.yml's %s must name its branches and nothing else: %s narrows when the job runs", ev.name, k)
			}
		}
	}
	job, ok := wf.Jobs["test"]
	if !ok {
		add("test.yml must keep its test job")
		return findings, true
	}
	if wf.Env != nil || job.Env != nil || job.If != nil || job.ContinueOnError != nil {
		add("the test job must have no env (on it or the workflow), if or continue-on-error: GOFLAGS there changes what go test does (workflow env=%v job env=%v if=%v continue-on-error=%v)",
			wf.Env, job.Env, job.If, job.ContinueOnError)
	}
	if wf.Defaults != nil || job.Defaults != nil || job.Container != nil || job.Services != nil {
		add("the test job must have no container, services or defaults (on it or the workflow): each changes how every step runs (workflow defaults=%v job defaults=%v container=%v services=%v)",
			wf.Defaults, job.Defaults, job.Container, job.Services)
	}
	switchesRace := regexp.MustCompile(`GOFLAGS|go env -w|GITHUB_ENV`)
	want := regexp.MustCompile(`^go test -count=1 -run '\^\(([A-Za-z0-9|]+)\)\$' \./internal/manifest/$`)
	var steps []step
	for _, st := range job.Steps {
		if switchesRace.MatchString(st.Run) {
			add("step %q can switch the race detector on for a later step: %s", st.Name, st.Run)
		}
		if strings.Contains(st.Run, "go test") && strings.Contains(st.Run, "./internal/manifest/") && strings.Contains(st.Run, "-run ") {
			steps = append(steps, st)
		}
	}
	if len(steps) != 1 {
		add("the test job must have one go test step that selects tests of ./internal/manifest/ by name, found %d", len(steps))
		return findings, true
	}
	st := steps[0]
	if st.Env != nil || st.If != nil || st.ContinueOnError != nil || st.Shell != nil || st.WorkingDirectory != nil {
		add("step %q must have no env, if, continue-on-error, shell or working-directory", st.Name)
	}
	m := want.FindStringSubmatch(strings.TrimSpace(st.Run))
	if m == nil {
		add("step %q must be exactly go test -count=1 -run '^(A|B)$' ./internal/manifest/ (no -race), got: %s", st.Name, st.Run)
		return findings, true
	}
	names := strings.Split(m[1], "|")
	if len(required) == 0 {
		add("no test is required of step %q: perPushTests is empty", st.Name)
	}
	for _, r := range required {
		if !slices.Contains(names, r) {
			add("step %q must run %s (perPushTests), runs %v", st.Name, r, names)
		}
	}
	for _, n := range names {
		if !slices.Contains(full, n) {
			add("step %q runs %s, which is not a full-form test (fullFormTests): renamed, or not a test that does less under the detector", st.Name, n)
		}
	}
	return findings, false
}

// weeklyOnlyTests are the full-form tests that run once a week only, by
// review: each is long, or compares generated cases. One has an absolute
// limit that is tighter there: TestBuildFileReadersScaleLinearly gives a
// reading two minutes without the detector and twelve under it
// (scalingTimeout). TestTheGradleEvaluatorStaysInsideTheChildsLimits was
// here for its run time, with gradleProbeTimeLimit judged only weekly, from
// 0.29.294 until it moved to perPushTests in 0.30.4. Every other test
// of fullFormTests must be in perPushTests (0.29.332, round 17: a test
// dropped from both perPushTests and the step passed every guard, and its
// time was then judged only weekly).
var weeklyOnlyTests = []func(*testing.T){
	TestNoRepeatedUnitIsReadInSuperLinearTime,
	TestBuildFileReadersScaleLinearly,
	TestGemLogicalLinesAnswersAsThePatternsDo,
	TestTheStagesAnswerAsTheLiteralStagesDoOnRandomTrees,
}

// TestEveryFullFormTestRunsOnEveryPushOrIsReviewedWeeklyOnly pins that
// fullFormTests is exactly perPushTests plus weeklyOnlyTests, with no name
// in both: leaving a test out of perPushTests needs a reviewed entry here.
func TestEveryFullFormTestRunsOnEveryPushOrIsReviewedWeeklyOnly(t *testing.T) {
	names := func(fs []func(*testing.T)) map[string]bool {
		m := map[string]bool{}
		for _, f := range fs {
			fn := runtime.FuncForPC(reflect.ValueOf(f).Pointer()).Name()
			m[fn[strings.LastIndex(fn, ".")+1:]] = true
		}
		return m
	}
	full, push, weekly := names(fullFormTests), names(perPushTests), names(weeklyOnlyTests)
	for n := range full {
		if push[n] == weekly[n] {
			t.Errorf("%s: in perPushTests %t, in weeklyOnlyTests %t; want exactly one", n, push[n], weekly[n])
		}
	}
	for n := range push {
		if !full[n] {
			t.Errorf("%s: in perPushTests but not fullFormTests", n)
		}
	}
	for n := range weekly {
		if !full[n] {
			t.Errorf("%s: in weeklyOnlyTests but not fullFormTests", n)
		}
	}
}

// Each way round 10's reviewer (C10-3) and round 9's rules found to keep
// the guard from running, or to run it under the detector, planted in a
// copy of test.yml, is a finding; the file as it is has none (the
// denominator: every planted evasion must change the file, and fail).
func TestTheFullFormGuardRefusesEveryPlantedEvasion(t *testing.T) {
	src := srctest.Read(t, ".github/workflows/test.yml")
	full := fullFormTestNames()
	required := testNames(perPushTests)
	if f, fatal := fullFormGuardFindings(src, full, required); len(f) != 0 || fatal {
		t.Fatalf("test.yml as it is: %v (fatal %v); want none", f, fatal)
	}
	const push = "  push:\n    branches: ['**']\n"
	const pr = "  pull_request:\n    branches: [main]\n"
	const runsOn = "    runs-on: ubuntu-latest\n"
	const guard = "./internal/manifest/\n"
	for _, c := range []struct{ name, old, new string }{
		{"push paths-ignore (C10-3)", push, push + "    paths-ignore: ['internal/manifest/**']\n"},
		{"push paths", push, push + "    paths: ['docs/**']\n"},
		{"push tags", push, push + "    tags: ['v*']\n"},
		{"push branches-ignore", push, push + "    branches-ignore: ['feature/**']\n"},
		{"pull_request paths-ignore", pr, pr + "    paths-ignore: ['internal/**']\n"},
		{"pull_request types", pr, pr + "    types: [closed]\n"},
		{"push branches narrowed", push, "  push:\n    branches: [main]\n"},
		{"job container env GOFLAGS (C10-3)", runsOn, runsOn + "    container:\n      image: golang:1.26\n      env:\n        GOFLAGS: -race\n"},
		{"job services", runsOn, runsOn + "    services:\n      db:\n        image: postgres:17\n"},
		{"job defaults shell (C10-3)", runsOn, runsOn + "    defaults:\n      run:\n        shell: \"true {0}\"\n"},
		{"workflow defaults shell", "\njobs:\n", "\ndefaults:\n  run:\n    shell: \"true {0}\"\n\njobs:\n"},
		{"workflow env", "\njobs:\n", "\nenv:\n  GOFLAGS: -race\n\njobs:\n"},
		{"job env", runsOn, runsOn + "    env:\n      GOFLAGS: -race\n"},
		{"job if", runsOn, runsOn + "    if: false\n"},
		{"step race", "go test -count=1 -run '^(TestGradleHostileFamiliesScaleLinearly", "go test -race -count=1 -run '^(TestGradleHostileFamiliesScaleLinearly"},
		{"step shell", guard, guard + "        shell: \"true {0}\"\n"},
		{"a step setting GOFLAGS", "      - name: Download dependencies\n        run: go mod download\n", "      - name: Download dependencies\n        run: go mod download && echo GOFLAGS=-race >> \"$GITHUB_ENV\"\n"},
	} {
		if strings.Count(src, c.old) != 1 {
			t.Errorf("%s: the text it plants beside is in test.yml %d times; want once", c.name, strings.Count(src, c.old))
			continue
		}
		mutated := strings.Replace(src, c.old, c.new, 1)
		if f, fatal := fullFormGuardFindings(mutated, full, required); len(f) == 0 && !fatal {
			t.Errorf("%s: no finding", c.name)
		}
	}
	// The step with any one of the required tests left out of its -run list
	// (round 16: 0.29.332's three names removed passed). The list is cut out
	// of the step's command itself, so every name is planted, wherever it
	// stands in the list.
	list := regexp.MustCompile(`go test -count=1 -run '\^\(([A-Za-z0-9|]+)\)\$' \./internal/manifest/`)
	m := list.FindAllStringSubmatchIndex(src, -1)
	if len(m) != 1 {
		t.Fatalf("test.yml has %d manifest -run lists of the step's form; want one", len(m))
	}
	names := strings.Split(src[m[0][2]:m[0][3]], "|")
	if len(required) == 0 {
		t.Fatal("perPushTests names no test (the denominator)")
	}
	for _, drop := range required {
		kept := slices.DeleteFunc(slices.Clone(names), func(n string) bool { return n == drop })
		if len(kept) != len(names)-1 {
			t.Errorf("%s: in the step %d times; want once", drop, len(names)-len(kept))
			continue
		}
		mutated := src[:m[0][2]] + strings.Join(kept, "|") + src[m[0][3]:]
		if f, fatal := fullFormGuardFindings(mutated, full, required); len(f) == 0 && !fatal {
			t.Errorf("the step without %s: no finding", drop)
		}
	}
}
