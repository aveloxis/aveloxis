// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"errors"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// fakeClient is a minimal implementation of platform.Client for testing
// ClientForRepo. Only the Platform() method is used; all other methods panic.
type fakeClient struct {
	platform.Client // embed to satisfy the interface without implementing every method
	plat            model.Platform
}

func (f *fakeClient) Platform() model.Platform { return f.plat }

// defaultGitLab is the hint list of gitlab.base_url's default (gitlab.com),
// as `aveloxis collect` passes it: the deployment's GitLab instance.
var defaultGitLab = platform.GitLabHints(platform.PublicGitLabAPIBase)

// The host guard (summary/77 §1 item 1) on the one-shot collection: a GitLab
// URL off the configured instance is never handed the GitLab client (it is
// another server's project, and the configured server's answer for its
// path is another's), and the refusal is the guard's typed error.
func TestClientForRepo_RefusesAGitLabURLOffTheConfiguredInstance(t *testing.T) {
	gh := &fakeClient{plat: model.PlatformGitHub}
	gl := &fakeClient{plat: model.PlatformGitLab}
	selfHosted := platform.GitLabHints("https://gitlab.example.org" + platform.GitLabAPISuffix)
	for _, c := range []struct {
		url   string
		hints []string
		ok    bool
	}{
		{"https://gitlab.com/group/project", defaultGitLab, true},
		{"https://gitlab.example.org/group/project", defaultGitLab, false},
		{"https://gitlab.example.org/group/project", selfHosted, true},
		{"https://gitlab.com/group/project", selfHosted, false},
		{"https://gitlab.com/group/project", nil, false},
	} {
		client, _, _, err := ClientForRepo(c.url, c.hints, gh, gl)
		if c.ok && (err != nil || client != gl) {
			t.Errorf("%s with %v: (%v, %v), want the GitLab client", c.url, c.hints, client, err)
		}
		if !c.ok && (client != nil || !errors.Is(err, platform.ErrGitLabHostNotConfigured)) {
			t.Errorf("%s with %v: (%v, %v), want no client and ErrGitLabHostNotConfigured", c.url, c.hints, client, err)
		}
	}
}

func TestClientForRepo_GitHub(t *testing.T) {
	gh := &fakeClient{plat: model.PlatformGitHub}
	gl := &fakeClient{plat: model.PlatformGitLab}

	client, owner, repo, err := ClientForRepo("https://github.com/torvalds/linux", nil, gh, gl)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client != gh {
		t.Error("expected GitHub client to be returned")
	}
	if owner != "torvalds" {
		t.Errorf("owner = %q, want %q", owner, "torvalds")
	}
	if repo != "linux" {
		t.Errorf("repo = %q, want %q", repo, "linux")
	}
}

func TestClientForRepo_GitLab(t *testing.T) {
	gh := &fakeClient{plat: model.PlatformGitHub}
	gl := &fakeClient{plat: model.PlatformGitLab}

	client, owner, repo, err := ClientForRepo("https://gitlab.com/gnachman/iterm2", defaultGitLab, gh, gl)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client != gl {
		t.Error("expected GitLab client to be returned")
	}
	if owner != "gnachman" {
		t.Errorf("owner = %q, want %q", owner, "gnachman")
	}
	if repo != "iterm2" {
		t.Errorf("repo = %q, want %q", repo, "iterm2")
	}
}

func TestClientForRepo_GitLabNested(t *testing.T) {
	gh := &fakeClient{plat: model.PlatformGitHub}
	gl := &fakeClient{plat: model.PlatformGitLab}

	client, owner, repo, err := ClientForRepo("https://gitlab.com/group/subgroup/project", defaultGitLab, gh, gl)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if client != gl {
		t.Error("expected GitLab client to be returned")
	}
	if owner != "group/subgroup" {
		t.Errorf("owner = %q, want %q", owner, "group/subgroup")
	}
	if repo != "project" {
		t.Errorf("repo = %q, want %q", repo, "project")
	}
}

func TestClientForRepo_InvalidURL(t *testing.T) {
	gh := &fakeClient{plat: model.PlatformGitHub}
	gl := &fakeClient{plat: model.PlatformGitLab}

	_, _, _, err := ClientForRepo("not-a-url", nil, gh, gl)
	if err == nil {
		t.Fatal("expected error for invalid URL")
	}
}

func TestClientForRepo_UnsupportedPlatform(t *testing.T) {
	gh := &fakeClient{plat: model.PlatformGitHub}
	gl := &fakeClient{plat: model.PlatformGitLab}

	// Bitbucket is not recognized by ParseRepoURL, so this should return an error.
	_, _, _, err := ClientForRepo("https://bitbucket.org/atlassian/stash", nil, gh, gl)
	if err == nil {
		t.Fatal("expected error for unsupported platform (Bitbucket)")
	}
}

func TestClientForRepo_EmptyURL(t *testing.T) {
	gh := &fakeClient{plat: model.PlatformGitHub}
	gl := &fakeClient{plat: model.PlatformGitLab}

	_, _, _, err := ClientForRepo("", nil, gh, gl)
	if err == nil {
		t.Fatal("expected error for empty URL")
	}
}
