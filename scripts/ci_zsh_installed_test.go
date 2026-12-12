// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"regexp"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestCIInstallsZshBeforeItsGoTests (operator, 2026-12-02): the docs' shell
// fences are checked against a Go rule everywhere, and the rule against its
// recorded zsh verdicts everywhere (TestZshRefusalRuleMatchesItsRecordedCalibration);
// only the comparison with a LIVE zsh (TestZshRefusalRuleMatchesZsh) needs
// the binary, and skips where it is absent. CI's Ubuntu runner has no zsh,
// so both jobs that run the scripts package install it, before their first
// step that runs Go tests. Without this pin the install could go and the
// live comparison would skip on every push again, silently (its skip is an
// allowed host-dependent census entry).
func TestCIInstallsZshBeforeItsGoTests(t *testing.T) {
	type step struct {
		Name string `yaml:"name"`
		Run  string `yaml:"run"`
	}
	type job struct {
		Steps []step `yaml:"steps"`
	}
	type workflow struct {
		Jobs map[string]job `yaml:"jobs"`
	}
	installsZsh := regexp.MustCompile(`apt-get\b[^\n]*\binstall\b[^\n]*\bzsh\b`)
	runsGoTests := regexp.MustCompile(`\bgo test\b|skip-census\.sh`)
	for _, c := range []struct{ path, job string }{
		{".github/workflows/test.yml", "test"},           // go test ./... (the scripts package among them)
		{".github/workflows/integration.yml", "migrate"}, // scripts/skip-census.sh, the whole suite
	} {
		var wf workflow
		if err := yaml.Unmarshal([]byte(srctest.Read(t, c.path)), &wf); err != nil {
			t.Fatalf("%s: %v", c.path, err)
		}
		j, ok := wf.Jobs[c.job]
		if !ok {
			t.Fatalf("%s has no job %q: the pin names the jobs that run the scripts package", c.path, c.job)
		}
		install, firstTests := -1, -1
		for i, s := range j.Steps {
			if install < 0 && installsZsh.MatchString(s.Run) {
				install = i
			}
			if firstTests < 0 && runsGoTests.MatchString(s.Run) {
				firstTests = i
			}
		}
		switch {
		case firstTests < 0:
			t.Errorf("%s job %s runs no Go tests any more: move this pin to the job that does", c.path, c.job)
		case install < 0:
			t.Errorf("%s job %s does not install zsh (apt-get install … zsh): TestZshRefusalRuleMatchesZsh skips there", c.path, c.job)
		case install > firstTests:
			t.Errorf("%s job %s installs zsh at step %d, after its first Go test step %d (%q)", c.path, c.job, install, firstTests, strings.TrimSpace(j.Steps[firstTests].Name))
		}
	}
}
