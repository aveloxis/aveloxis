// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"errors"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The host guard (summary/77 §1, item 1; the forge-instances release's decided form, brought
// forward): a GitLab repository whose host is not the configured GitLab
// instance is stored and collected as generic git (3). Its users' numbers
// are another server's, and filing it under platform 2 would read them as
// the configured server's (SR-6). The host is compared through the one host
// rule, OnGitLabInstance (model.MatchInstanceWebBase over
// model.NormalizeInstanceWebBase's form), on both sides: the configured
// gitlab.base_url as GitLabHints derives it, and the repository's URL.
func TestRepoPlatformOnDeploymentKeepsGitLabOnlyOnTheConfiguredInstance(t *testing.T) {
	gl, gh, git := model.PlatformGitLab, model.PlatformGitHub, model.PlatformGenericGit
	cases := []struct {
		what    string
		apiBase string // gitlab.base_url
		p       model.Platform
		url     string
		want    model.Platform
	}{
		// The default instance, gitlab.com, spelled every way.
		{"default, the canonical URL", PublicGitLabAPIBase, gl, "https://gitlab.com/group/project", gl},
		{"default, a schemeless URL", PublicGitLabAPIBase, gl, "gitlab.com/group/project", gl},
		{"default, http", PublicGitLabAPIBase, gl, "http://gitlab.com/group/project", gl},
		{"default, host in another case", PublicGitLabAPIBase, gl, "https://GitLab.COM/group/project", gl},
		{"default, a trailing slash", PublicGitLabAPIBase, gl, "https://gitlab.com/group/project/", gl},
		{"default, www.", PublicGitLabAPIBase, gl, "https://www.gitlab.com/group/project", gl},
		{"default, the default port", PublicGitLabAPIBase, gl, "https://gitlab.com:443/group/project", gl},
		{"default, a nested group", PublicGitLabAPIBase, gl, "https://gitlab.com/a/b/c/project.git", gl},
		{"configured in another case, with a slash", "https://GitLab.com/api/v4/", gl, "https://gitlab.com/group/project", gl},
		{"configured with www.", "https://www.gitlab.com/api/v4", gl, "https://gitlab.com/group/project", gl},
		// Another host is another server.
		{"default, another port", PublicGitLabAPIBase, gl, "https://gitlab.com:8443/group/project", git},
		{"default, a self-hosted GitLab", PublicGitLabAPIBase, gl, "https://gitlab.example.org/group/project", git},
		{"default, a subdomain of gitlab.com", PublicGitLabAPIBase, gl, "https://gitlab.com.example.org/group/project", git},
		{"default, gitlab.missouri.edu", PublicGitLabAPIBase, gl, "https://gitlab.missouri.edu/group/project", git},
		// A self-hosted instance configured: gitlab.com is the other server.
		{"self-hosted, gitlab.com", "https://gitlab.example.org/api/v4", gl, "https://gitlab.com/group/project", git},
		{"self-hosted, its own URL", "https://gitlab.example.org/api/v4", gl, "https://gitlab.example.org/group/project", gl},
		{"self-hosted, its own URL, www. and case", "https://gitlab.example.org/api/v4", gl, "https://WWW.GitLab.Example.org/group/project", gl},
		{"self-hosted with a port, its own URL", "https://gitlab.example.org:8443/api/v4", gl, "https://gitlab.example.org:8443/group/project", gl},
		{"self-hosted with a port, no port", "https://gitlab.example.org:8443/api/v4", gl, "https://gitlab.example.org/group/project", git},
		{"self-hosted under a sub-path, its URL", "https://example.org/gitlab/api/v4", gl, "https://example.org/gitlab/group/project", gl},
		{"self-hosted under a sub-path, the host's root", "https://example.org/gitlab/api/v4", gl, "https://example.org/group/project", git},
		// No GitLab instance configured: no GitLab repository at all.
		{"no instance, gitlab.com", "", gl, "https://gitlab.com/group/project", git},
		// Only the GitLab family is guarded.
		{"GitHub is left as it is", "https://gitlab.example.org/api/v4", gh, "https://github.com/o/r", gh},
		{"generic git stays", PublicGitLabAPIBase, git, "https://git.example.org/o/r", git},
		{"a GitLab server id of the reserved range", PublicGitLabAPIBase, model.GitLabInstanceIDMin, "https://gitlab.example.org/g/p", git},
	}
	for _, c := range cases {
		hints := GitLabHints(c.apiBase)
		if got := RepoPlatformOnDeployment(c.p, c.url, hints); got != c.want {
			t.Errorf("%s: gitlab.base_url %q, platform %d, %s: got platform %d, want %d", c.what, c.apiBase, c.p, c.url, got, c.want)
		}
		err := GitLabRepoHostCheck(c.p, c.url, hints)
		if off := c.p.IsGitLab() && c.want == git; off != errors.Is(err, ErrGitLabHostNotConfigured) {
			t.Errorf("%s: GitLabRepoHostCheck = %v, want ErrGitLabHostNotConfigured: %v", c.what, err, off)
		}
		if err == nil != (c.want == c.p) {
			t.Errorf("%s: GitLabRepoHostCheck = %v while the platform is %d -> %d", c.what, err, c.p, c.want)
		}
	}
}

// The refusal names the repository's host, the configured instance and the
// fix, so last_error tells the operator what to do. It says nothing of what
// its caller does (review round 1 of 0.29.296, B5): it said "its API phases
// are skipped and it is collected git-only", which is wrong where
// `aveloxis collect` returns it (nothing is collected), and the backfills and
// heal-collection-gaps skip the repository altogether. Each caller says what
// IT does, and the job's last_error keeps the sentinel as its prefix.
func TestTheGitLabHostRefusalNamesTheHostAndTheFix(t *testing.T) {
	err := GitLabRepoHostCheck(model.PlatformGitLab, "https://gitlab.example.org/g/p", GitLabHints(PublicGitLabAPIBase))
	if err == nil {
		t.Fatal("no refusal for a repository on another GitLab host")
	}
	if !strings.HasPrefix(err.Error(), "repository is on a GitLab host that is not the configured GitLab instance") {
		t.Errorf("the refusal %q does not begin with the prefix the docs give for last_error", err)
	}
	for _, want := range []string{"gitlab.example.org", "https://gitlab.com", "gitlab.base_url"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not name %q", err, want)
		}
	}
	for _, claim := range []string{"git-only", "skipped", "collected", "phases"} {
		if strings.Contains(err.Error(), claim) {
			t.Errorf("the refusal %q says %q: what happens to the repository is its caller's to say", err, claim)
		}
	}
	err = GitLabRepoHostCheck(model.PlatformGitLab, "https://gitlab.com/g/p", nil)
	if err == nil || !strings.Contains(err.Error(), "no GitLab instance is configured") {
		t.Errorf("with no instance configured: %v, want a refusal that says so", err)
	}
}
