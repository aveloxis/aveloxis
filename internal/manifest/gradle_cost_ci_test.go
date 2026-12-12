// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"regexp"
	"slices"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
	"gopkg.in/yaml.v3"
)

// TestTheFullFormGuardRunsOnEveryPush pins test.yml's step that runs
// TestGradleHostileFamiliesScaleLinearly without the race detector (the
// whole-branch review of 0.29.315 to 0.29.327, round 9, C9-2: the guard
// judges wall time only without it, every other step of the job runs this
// package under it, and the reverted X-1 and Q7-1 passed all its families
// there; only the weekly manifest-speed job judged their time). The test
// job of a workflow that runs on every push and on pull requests has
// exactly one go test step for this package that selects tests by name:
// its whole command is go test -count=1 over an anchored list of
// full-form tests (fullFormTests, so a renamed test fails here), the guard
// among them, with no -race; no if, continue-on-error, env, shell or
// working-directory on it; no env on the job or the workflow, and no step
// of the job that can switch the detector on for a later one (GOFLAGS,
// go env -w, a line appended to $GITHUB_ENV).
func TestTheFullFormGuardRunsOnEveryPush(t *testing.T) {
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
			Push struct {
				Branches []string `yaml:"branches"`
			} `yaml:"push"`
			PullRequest any `yaml:"pull_request"`
		} `yaml:"on"`
		Env  any `yaml:"env"`
		Jobs map[string]struct {
			Env             any    `yaml:"env"`
			If              any    `yaml:"if"`
			ContinueOnError any    `yaml:"continue-on-error"`
			Steps           []step `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(srctest.Read(t, ".github/workflows/test.yml")), &wf); err != nil {
		t.Fatalf("test.yml does not parse: %v", err)
	}
	if !slices.Equal(wf.On.Push.Branches, []string{"**"}) || wf.On.PullRequest == nil {
		t.Errorf("test.yml must run on a push to every branch and on pull requests (push branches %v, pull_request %v)", wf.On.Push.Branches, wf.On.PullRequest)
	}
	job, ok := wf.Jobs["test"]
	if !ok {
		t.Fatal("test.yml must keep its test job")
	}
	if wf.Env != nil || job.Env != nil || job.If != nil || job.ContinueOnError != nil {
		t.Errorf("the test job must have no env (on it or the workflow), if or continue-on-error: GOFLAGS there changes what go test does (workflow env=%v job env=%v if=%v continue-on-error=%v)",
			wf.Env, job.Env, job.If, job.ContinueOnError)
	}
	switchesRace := regexp.MustCompile(`GOFLAGS|go env -w|GITHUB_ENV`)
	want := regexp.MustCompile(`^go test -count=1 -run '\^\(([A-Za-z|]+)\)\$' \./internal/manifest/$`)
	var steps []step
	for _, st := range job.Steps {
		if switchesRace.MatchString(st.Run) {
			t.Errorf("step %q can switch the race detector on for a later step: %s", st.Name, st.Run)
		}
		if strings.Contains(st.Run, "go test") && strings.Contains(st.Run, "./internal/manifest/") && strings.Contains(st.Run, "-run ") {
			steps = append(steps, st)
		}
	}
	if len(steps) != 1 {
		t.Fatalf("the test job must have one go test step that selects tests of ./internal/manifest/ by name, found %d", len(steps))
	}
	st := steps[0]
	if st.Env != nil || st.If != nil || st.ContinueOnError != nil || st.Shell != nil || st.WorkingDirectory != nil {
		t.Errorf("step %q must have no env, if, continue-on-error, shell or working-directory", st.Name)
	}
	m := want.FindStringSubmatch(strings.TrimSpace(st.Run))
	if m == nil {
		t.Fatalf("step %q must be exactly go test -count=1 -run '^(A|B)$' ./internal/manifest/ (no -race), got: %s", st.Name, st.Run)
	}
	names := strings.Split(m[1], "|")
	if !slices.Contains(names, "TestGradleHostileFamiliesScaleLinearly") {
		t.Errorf("step %q must run TestGradleHostileFamiliesScaleLinearly, runs %v", st.Name, names)
	}
	full := fullFormTestNames()
	for _, n := range names {
		if !slices.Contains(full, n) {
			t.Errorf("step %q runs %s, which is not a full-form test (fullFormTests): renamed, or not a test that does less under the detector", st.Name, n)
		}
	}
}
