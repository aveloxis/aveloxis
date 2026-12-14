// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
	"gopkg.in/yaml.v3"
)

// TestCIWorkflowsExist verifies all required GitHub Actions workflow files are present.
func TestCIWorkflowsExist(t *testing.T) {
	// Find the repo root by walking up from the test directory.
	root := srctest.Root(t)
	if root == "" {
		t.Fatal("source structure changed (a skip would hide it): could not find repo root")
	}

	required := map[string]string{
		"test.yml":            "Go tests on every push",
		"container-build.yml": "Docker/Podman build test on PRs",
		"docker-publish.yml":  "Docker image publish on main push",
		"codeql.yml":          "CodeQL security analysis on PRs",
		"lint.yml":            "Linting checks on PRs",
		"docs.yml":            "Sphinx docs build with warnings-as-errors on PRs",
	}

	for filename, purpose := range required {
		path := filepath.Join(root, ".github", "workflows", filename)
		if _, err := os.Stat(path); os.IsNotExist(err) {
			t.Errorf("missing CI workflow %s (%s)", filename, purpose)
		}
	}
}

// TestDockerfileExists verifies the Dockerfile is present for container builds.
func TestDockerfileExists(t *testing.T) {
	root := srctest.Root(t)
	if root == "" {
		t.Fatal("source structure changed (a skip would hide it): could not find repo root")
	}
	path := filepath.Join(root, "Dockerfile")
	if _, err := os.Stat(path); os.IsNotExist(err) {
		t.Error("missing Dockerfile in repo root")
	}
}

// TestCIBadgesInREADME verifies the README has CI status badges.
func TestCIBadgesInREADME(t *testing.T) {
	root := srctest.Root(t)
	if root == "" {
		t.Fatal("source structure changed (a skip would hide it): could not find repo root")
	}
	data, err := os.ReadFile(filepath.Join(root, "README.md"))
	if err != nil {
		t.Fatalf("could not read README.md: %v", err)
	}
	readme := string(data)

	badges := []string{"test.yml", "lint.yml", "codeql.yml", "container-build.yml", "docker-publish.yml"}
	for _, badge := range badges {
		if !strings.Contains(readme, badge) {
			t.Errorf("README.md missing badge for %s", badge)
		}
	}
}

// TestGolangciLintRunsWithoutItsCache — v0.29.65 (PR #212): from
// 2026-09-22 10:34 every golangci-lint run on a PR failed with SA5011
// "possible nil pointer dereference" on test sites guarded by t.Fatal,
// while the same job's plain `staticcheck ./...` step (no cache) passed,
// the same tree linted clean locally (also as linux/amd64 with Go 1.26.0),
// and a docs-only Dependabot PR failed too. The flagged files differed
// from run to run with Go, linter and cache key identical: the restored
// analysis cache had lost the fact that t.Fatal does not return. The step
// takes seconds, so it runs uncached.
func TestGolangciLintRunsWithoutItsCache(t *testing.T) {
	src := srctest.Read(t, ".github/workflows/lint.yml")
	step := src[strings.Index(src, "uses: golangci/golangci-lint-action@"):]
	if end := strings.Index(step, "\n      - "); end > 0 {
		step = step[:end]
	}
	if !strings.Contains(step, "skip-cache: true") {
		t.Error("the golangci-lint step must set skip-cache: true (a stale restored cache produced false SA5011 failures)")
	}
}

// TestOfficialSBOMValidatorsAreScheduled — v0.29.67 (worklist 53): the
// official-validator check skips unless AVELOXIS_TEST_SBOM_TOOLS is set, and
// "an unscheduled canary provides no protection" (network-canary.yml, the
// v0.27.29 audit). The workflow is PARSED (review round 11: substring and
// banned-word checks passed on "needs: tools", "|| true" and a dropped line
// continuation, each of which switches the check off). Asserted:
//   - the workflow keeps its schedule;
//   - the sbom-validators job exists, with no needs / if / continue-on-error
//     (round 9: as steps after the tool canaries it was skipped whenever
//     they failed; "needs: tools" would bring that back);
//   - one step installs both validators;
//   - the test step gets the variable through step-level env (no shell line
//     can drop it), runs exactly the validator test, whose name is taken from
//     the function so a rename cannot leave "-run <old name>" running no
//     tests (round 12), and has no shell, working-directory, if or
//     continue-on-error that could neutralise it; the variable's name is the
//     test's own constant (round 13), and no workflow-level defaults exist.
func TestOfficialSBOMValidatorsAreScheduled(t *testing.T) {
	var wf struct {
		Defaults any `yaml:"defaults"`
		On       struct {
			Schedule []map[string]string `yaml:"schedule"`
		} `yaml:"on"`
		Jobs map[string]struct {
			Needs           any `yaml:"needs"`
			If              any `yaml:"if"`
			ContinueOnError any `yaml:"continue-on-error"`
			Defaults        any `yaml:"defaults"`
			Steps           []struct {
				Name             string            `yaml:"name"`
				If               any               `yaml:"if"`
				ContinueOnError  any               `yaml:"continue-on-error"`
				Shell            any               `yaml:"shell"`
				WorkingDirectory any               `yaml:"working-directory"`
				Env              map[string]string `yaml:"env"`
				Run              string            `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(srctest.Read(t, ".github/workflows/network-canary.yml")), &wf); err != nil {
		t.Fatalf("network-canary.yml does not parse: %v", err)
	}
	if len(wf.On.Schedule) == 0 {
		t.Error("network-canary.yml must keep its schedule trigger")
	}
	// Workflow-level defaults apply run.shell / working-directory to every
	// job's steps, the job-level rule one level up (review round 13).
	if wf.Defaults != nil {
		t.Errorf("network-canary.yml must have no workflow-level defaults (%v)", wf.Defaults)
	}
	job, ok := wf.Jobs["sbom-validators"]
	if !ok {
		t.Fatal("network-canary.yml must run the SBOM validators in their own job, sbom-validators")
	}
	if job.Needs != nil || job.If != nil || job.ContinueOnError != nil || job.Defaults != nil {
		t.Errorf("the sbom-validators job must have no needs, if, continue-on-error or defaults (needs=%v if=%v continue-on-error=%v defaults=%v)", job.Needs, job.If, job.ContinueOnError, job.Defaults)
	}
	// The scheduled test's name comes from the function itself (review
	// round 12): a rename breaks this build instead of leaving the weekly
	// job running "go test -run <old name>", which exits 0 with no tests.
	fn := runtime.FuncForPC(reflect.ValueOf(TestSBOMsPassTheOfficialValidators).Pointer()).Name()
	testName := fn[strings.LastIndex(fn, ".")+1:]
	wantRun := "go test ./internal/collector/ -run " + testName + " -count=1 -v"
	installed, ran := false, false
	for _, st := range job.Steps {
		if st.If != nil || st.ContinueOnError != nil || st.Shell != nil || st.WorkingDirectory != nil {
			t.Errorf("step %q must have no if, continue-on-error, shell or working-directory", st.Name)
		}
		if strings.Contains(st.Run, "install -q spdx-tools 'cyclonedx-python-lib[json-validation]'") {
			installed = true
		}
		if strings.Contains(st.Run, "-run "+testName) {
			ran = true
			if got := st.Env[sbomToolsEnv]; got != "${{ runner.temp }}/sbomtools/bin/python" {
				t.Errorf("the validator step must set %s in its env (got %q)", sbomToolsEnv, got)
			}
			if strings.TrimSpace(st.Run) != wantRun {
				t.Errorf("the validator step must run only the test, so no shell can swallow its failure: %q", st.Run)
			}
		}
	}
	if !installed || !ran {
		t.Errorf("sbom-validators must install both validators (%v) and run the test (%v)", installed, ran)
	}
}

// TestCanaryToolsJobInstallsThroughTheBinary — 0.29.231 (operator,
// 2026-11-24: "have the canary install through aveloxis install-tools as
// that is how any operator is going to do it"). Until then the weekly tools
// job carried its own pipx and go install lines, so it proved a copy of the
// install and never the binary's: the copy stayed unpinned for five weeks
// (red since 2026-10-19) and, once pinned by hand, would have stayed green
// while install-tools broke. The workflow is PARSED, as the SBOM job's test
// does, and comment lines are dropped before any match. Asserted:
//   - the tools job exists, with no needs, if, continue-on-error or defaults;
//   - one step builds the binary from the checkout and runs install-tools,
//     each as a whole line, so no "|| true" or pipe can swallow a failure
//     (install-tools exits non-zero on a failed or off-PATH tool);
//   - the job's run lines are EXACTLY the six below, in order (0.29.234,
//     review round 18: the first form looked for the install line and for
//     the test names among whatever else was there, so a line continuation
//     before the install, a `set +e`, another installer it did not list, or
//     `go test` of another package naming the test all passed). Any other
//     line is a failure, whatever it does;
//   - the only actions are the checkout and the Go set-up;
//   - the canary lines run under AVELOXIS_TEST_TOOLS=1, with the test names
//     taken from the functions, so a rename breaks this build.
func TestCanaryToolsJobInstallsThroughTheBinary(t *testing.T) {
	var wf struct {
		Env      any `yaml:"env"`
		Defaults any `yaml:"defaults"`
		Jobs     map[string]struct {
			Needs           any `yaml:"needs"`
			If              any `yaml:"if"`
			ContinueOnError any `yaml:"continue-on-error"`
			Defaults        any `yaml:"defaults"`
			Env             any `yaml:"env"`
			Container       any `yaml:"container"`
			Strategy        any `yaml:"strategy"`
			Services        any `yaml:"services"`
			Steps           []struct {
				Name             string            `yaml:"name"`
				Uses             string            `yaml:"uses"`
				If               any               `yaml:"if"`
				ContinueOnError  any               `yaml:"continue-on-error"`
				Shell            any               `yaml:"shell"`
				WorkingDirectory any               `yaml:"working-directory"`
				Env              map[string]string `yaml:"env"`
				Run              string            `yaml:"run"`
			} `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(srctest.Read(t, ".github/workflows/network-canary.yml")), &wf); err != nil {
		t.Fatalf("network-canary.yml does not parse: %v", err)
	}
	job, ok := wf.Jobs["tools"]
	if !ok {
		t.Fatal("network-canary.yml must keep the tools job")
	}
	// Round 19, finding 4: the job-level rule one level up. A workflow
	// env such as GOFLAGS=-list=. makes every `go test -run` line list
	// tests and exit 0 with the lines below unchanged.
	if wf.Env != nil {
		t.Errorf("network-canary.yml must have no workflow-level env (%v)", wf.Env)
	}
	// Round 20: and no workflow-level defaults, as the SBOM job's test
	// requires. `defaults: run: shell: bash {0}` drops -e, so a failing
	// canary line is swallowed by the line after it.
	if wf.Defaults != nil {
		t.Errorf("network-canary.yml must have no workflow-level defaults (%v)", wf.Defaults)
	}
	if job.Needs != nil || job.If != nil || job.ContinueOnError != nil || job.Defaults != nil {
		t.Errorf("the tools job must have no needs, if, continue-on-error or defaults (needs=%v if=%v continue-on-error=%v defaults=%v)", job.Needs, job.If, job.ContinueOnError, job.Defaults)
	}
	// 0.29.234 (round 18): a job-level env can turn the canaries off
	// (AVELOXIS_TEST_TOOLS=0 is read by the step env first, but GOFLAGS is
	// not), and a container, matrix or service changes what "a host" is.
	if job.Env != nil || job.Container != nil || job.Strategy != nil || job.Services != nil {
		t.Errorf("the tools job must have no env, container, strategy or services (env=%v container=%v strategy=%v services=%v)", job.Env, job.Container, job.Strategy, job.Services)
	}
	// codeLines is a run block without its comment and blank lines.
	codeLines := func(run string) []string {
		var out []string
		for _, line := range strings.Split(run, "\n") {
			line = strings.TrimSpace(line)
			if line == "" || strings.HasPrefix(line, "#") {
				continue
			}
			out = append(out, line)
		}
		return out
	}
	name := func(fn any) string {
		n := runtime.FuncForPC(reflect.ValueOf(fn).Pointer()).Name()
		return n[strings.LastIndex(n, ".")+1:]
	}
	const pkg = "go test ./internal/collector/ -run "
	wantInstall := []string{
		`go build -o "$RUNNER_TEMP/aveloxis" ./cmd/aveloxis`,
		`"$RUNNER_TEMP/aveloxis" install-tools`,
	}
	wantCanaries := []string{
		pkg + name(TestLiveScancodeOutputShape) + " -count=1 -v -timeout 15m",
		pkg + "'" + name(TestLiveSCCOutputShape) + "|" + name(TestLiveSCCStreamingDecodeMatchesUnmarshal) + "' -count=1 -v",
		pkg + name(TestLiveScorecardOutputShape) + " -count=1 -v",
	}
	allowedUses := map[string]bool{"actions/checkout@v4": true, "actions/setup-go@v5": true}
	var gotInstall, gotCanaries []string
	for _, st := range job.Steps {
		if st.If != nil || st.ContinueOnError != nil || st.Shell != nil || st.WorkingDirectory != nil {
			t.Errorf("step %q must have no if, continue-on-error, shell or working-directory", st.Name)
		}
		if st.Uses != "" {
			if !allowedUses[st.Uses] {
				t.Errorf("the tools job may use only the checkout and the Go set-up, not %q: an action can install a tool beside the binary", st.Uses)
			}
			continue
		}
		lines := codeLines(st.Run)
		if st.Env["AVELOXIS_TEST_TOOLS"] == "1" {
			if len(st.Env) != 1 {
				t.Errorf("the canary step's env must be AVELOXIS_TEST_TOOLS alone, got %v", st.Env)
			}
			gotCanaries = append(gotCanaries, lines...)
			continue
		}
		if len(st.Env) != 0 {
			t.Errorf("step %q must set no env, got %v", st.Name, st.Env)
		}
		gotInstall = append(gotInstall, lines...)
	}
	if !reflect.DeepEqual(gotInstall, wantInstall) {
		t.Errorf("the tools job must install with exactly these lines and no other:\n  %s\ngot:\n  %s", strings.Join(wantInstall, "\n  "), strings.Join(gotInstall, "\n  "))
	}
	if !reflect.DeepEqual(gotCanaries, wantCanaries) {
		t.Errorf("the tools job must run exactly these canary lines under AVELOXIS_TEST_TOOLS=1:\n  %s\ngot:\n  %s", strings.Join(wantCanaries, "\n  "), strings.Join(gotCanaries, "\n  "))
	}
}

// The second scancode install (summary/70 5.11 group D): a job of the weekly
// workflow installs scancode WITHOUT the pluggy bound and runs the scancode
// output canary, allowed to fail, so that the first release that starts with
// the newest pluggy shows (a green run) and scancodePluggyPin can go. Held:
// the job exists and may fail (continue-on-error: true, at the job); it
// installs scancodePipxPackage through pipx with no pluggy bound anywhere in
// it, injecting typecode-libmagic as install-tools does; it runs exactly the
// scancode canary, by the function's name, under AVELOXIS_TEST_TOOLS=1; and
// the tools job (the one that must stay green) is not allowed to fail.
func TestTheUnpinnedScancodeJobIsAllowedToFail(t *testing.T) {
	type step struct {
		Name            string            `yaml:"name"`
		Uses            string            `yaml:"uses"`
		ContinueOnError any               `yaml:"continue-on-error"`
		Env             map[string]string `yaml:"env"`
		Run             string            `yaml:"run"`
	}
	var wf struct {
		Jobs map[string]struct {
			Needs           any    `yaml:"needs"`
			If              any    `yaml:"if"`
			ContinueOnError any    `yaml:"continue-on-error"`
			Env             any    `yaml:"env"`
			Steps           []step `yaml:"steps"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(srctest.Read(t, ".github/workflows/network-canary.yml")), &wf); err != nil {
		t.Fatalf("network-canary.yml does not parse: %v", err)
	}
	job, ok := wf.Jobs["scancode-unpinned"]
	if !ok {
		t.Fatal("network-canary.yml must have the scancode-unpinned job")
	}
	if job.ContinueOnError != true {
		t.Errorf("the scancode-unpinned job must be allowed to fail (continue-on-error: true at the job), got %v", job.ContinueOnError)
	}
	if job.Needs != nil || job.If != nil || job.Env != nil {
		t.Errorf("the scancode-unpinned job must have no needs, if or env (needs=%v if=%v env=%v)", job.Needs, job.If, job.Env)
	}
	if tools := wf.Jobs["tools"]; tools.ContinueOnError != nil {
		t.Errorf("the tools job must not be allowed to fail (continue-on-error=%v): its install is the one an operator runs", tools.ContinueOnError)
	}
	codeLines := func(run string) []string {
		var out []string
		for _, line := range strings.Split(run, "\n") {
			if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
				out = append(out, line)
			}
		}
		return out
	}
	name := runtime.FuncForPC(reflect.ValueOf(TestLiveScancodeOutputShape).Pointer()).Name()
	name = name[strings.LastIndex(name, ".")+1:]
	wantInstall := []string{
		"pipx install " + scancodePipxPackage,
		"pipx inject " + scancodePipxPackage + " typecode-libmagic",
	}
	wantCanary := []string{"go test ./internal/collector/ -run " + name + " -count=1 -v -timeout 15m"}
	var gotInstall, gotCanary []string
	for _, st := range job.Steps {
		if st.ContinueOnError != nil {
			t.Errorf("step %q: the job, not a step, is allowed to fail", st.Name)
		}
		if st.Uses != "" {
			continue
		}
		if strings.Contains(strings.ToLower(st.Run), "pluggy") {
			t.Errorf("step %q names pluggy: this job installs scancode WITHOUT the bound", st.Name)
		}
		if st.Env["AVELOXIS_TEST_TOOLS"] == "1" {
			gotCanary = append(gotCanary, codeLines(st.Run)...)
			continue
		}
		gotInstall = append(gotInstall, codeLines(st.Run)...)
	}
	if !reflect.DeepEqual(gotInstall, wantInstall) {
		t.Errorf("the scancode-unpinned job must install with exactly:\n  %s\ngot:\n  %s", strings.Join(wantInstall, "\n  "), strings.Join(gotInstall, "\n  "))
	}
	if !reflect.DeepEqual(gotCanary, wantCanary) {
		t.Errorf("the scancode-unpinned job must run exactly the scancode canary under AVELOXIS_TEST_TOOLS=1:\n  %s\ngot:\n  %s", strings.Join(wantCanary, "\n  "), strings.Join(gotCanary, "\n  "))
	}
}
