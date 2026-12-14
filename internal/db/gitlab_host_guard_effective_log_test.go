// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// The effective value (review round 1 of 0.29.296, M2; SR-10's "log the
// EFFECTIVE value"): every process that tells its store the GitLab instance
// (SetGitLabBaseURL) logs ONE INFO line naming the web base the host guard
// compares against, after the transform (platform.GitLabHints of
// gitlab.base_url), or that none is configured and every GitLab URL is stored
// as generic git.
func TestSetGitLabBaseURLLogsTheInstanceTheHostGuardComparesAgainst(t *testing.T) {
	for _, c := range []struct {
		apiBase string
		want    string
	}{
		{platform.PublicGitLabAPIBase, "gitlab_instance=https://gitlab.com"},
		{"https://gitlab.example.invalid/api/v4/", "gitlab_instance=https://gitlab.example.invalid"},
		{"https://example.invalid/gitlab/api/v4", "gitlab_instance=https://example.invalid/gitlab"},
		{"", `gitlab_instance="none (gitlab.base_url is empty): every GitLab URL is stored as generic git"`},
	} {
		var buf bytes.Buffer
		s := &PostgresStore{logger: slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))}
		s.SetGitLabBaseURL(c.apiBase)
		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) != 1 || !strings.Contains(lines[0], "level=INFO") || !strings.Contains(lines[0], "host guard") {
			t.Errorf("gitlab.base_url %q: logged %q, want one INFO line of the host guard", c.apiBase, buf.String())
			continue
		}
		if !strings.Contains(lines[0], c.want) {
			t.Errorf("gitlab.base_url %q: the line %q does not carry %s", c.apiBase, lines[0], c.want)
		}
	}
}
