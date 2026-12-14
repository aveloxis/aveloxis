// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// One reading of gitlab.base_url in the scheduler (review round 1 of
// 0.29.296, B7): the host guard read a missing GitLab block as gitlab.com and
// the org scans (gitlabAPIBase) read it as "". gitlab.com is the config's
// default, which serve always passes, so both take it; "" stays an operator's
// explicit "no GitLab instance", for both.
func TestTheSchedulerReadsGitLabBaseURLOneWay(t *testing.T) {
	gitlabCom := &model.Repo{Platform: model.PlatformGitLab, GitURL: "https://gitlab.com/g/p"}
	for _, c := range []struct {
		what     string
		gl       *config.PlatformConfig
		wantBase string
		wantWeb  string
	}{
		{"no GitLab block", nil, platform.PublicGitLabAPIBase, "https://gitlab.com"},
		{"gitlab.base_url empty", &config.PlatformConfig{BaseURL: ""}, "", ""},
		{"self-hosted", &config.PlatformConfig{BaseURL: "https://gitlab.example.invalid/api/v4"}, "https://gitlab.example.invalid/api/v4", "https://gitlab.example.invalid"},
	} {
		s := &Scheduler{cfg: Config{GitLab: c.gl}}
		if got := s.gitlabAPIBase(); got != c.wantBase {
			t.Errorf("%s: gitlabAPIBase = %q, want %q", c.what, got, c.wantBase)
		}
		if got := s.gitlabWebBase(); got != c.wantWeb {
			t.Errorf("%s: gitlabWebBase = %q, want %q", c.what, got, c.wantWeb)
		}
		// The guard agrees with the org scans' base: gitlab.com is GitLab
		// exactly when the base's web host is gitlab.com.
		if refused := s.gitLabHostCheck(gitlabCom) != nil; refused != (c.wantWeb != "https://gitlab.com") {
			t.Errorf("%s: the host guard refuses gitlab.com: %v, while the org scans' web base is %q", c.what, refused, c.wantWeb)
		}
	}
	// Nothing else in the package reads the GitLab block itself.
	for file, code := range srctest.PackageFiles(t, "internal/scheduler", 20) {
		for name, body := range srctest.FuncParts(t, srctest.StripGoComments(code)) {
			if name != "gitlabAPIBase" && strings.Contains(body, "cfg.GitLab") {
				t.Errorf("%s (%s) reads cfg.GitLab: read gitlab.base_url through gitlabAPIBase, the one reading", name, file)
			}
		}
	}
}
