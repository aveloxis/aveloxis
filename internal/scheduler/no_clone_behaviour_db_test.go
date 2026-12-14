// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// The no-clone guard by behaviour (summary/70 5.11 group C; the source pin
// TestNoCloneSkipsAnalysisAndScorecard stays): on GitHub, GitLab and
// generic git, a repository the facade could not clone (its clone
// directory cannot be created, so no bare clone exists) is not analysed and
// not scored. runFacadeAndAnalysis returns the facade's error and no
// results, says why it skips, records in the coverage record that the
// analysis did not run for want of a clone, and logs nothing of an
// analysis or a scorecard run.
func TestTheNoCloneGuardSkipsAnalysisAndScorecardOnEveryPlatform(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions")
	}
	parent := filepath.Join(t.TempDir(), "ro")
	if err := os.Mkdir(parent, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(parent, 0o700) })
	clones := filepath.Join(parent, "clones")
	if err := os.MkdirAll(clones, 0o700); err == nil {
		t.Skip("this process can create directories under a read-only parent")
	}
	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	stamp := time.Now().UnixNano()
	for _, c := range []struct {
		name     string
		platform model.Platform
		url      string
	}{
		// A closed port on this host, over git://: nothing here may reach a
		// real forge (the test main's outbound policy trusts loopback), and
		// a scheme with no redirects is not probed over HTTP (an http
		// address waits out the probe's retry ladder, about 13 s), so the
		// facade goes straight to the clone directory it cannot create.
		{"github", model.PlatformGitHub, "git://127.0.0.1:1/_avnoclone/gh%d"},
		{"gitlab", model.PlatformGitLab, "git://127.0.0.1:1/_avnoclone/gl%d"},
		{"generic git", model.PlatformGenericGit, "git://127.0.0.1:1/_avnoclone/gg%d.git"},
	} {
		t.Run(c.name, func(t *testing.T) {
			url := fmt.Sprintf(c.url, stamp)
			name := strings.TrimSuffix(url[strings.LastIndex(url, "/")+1:], ".git")
			repo := &model.Repo{Platform: c.platform, GitURL: url, Owner: "_avnoclone", Name: name}
			repoID, err := store.UpsertRepo(ctx, repo)
			if err != nil {
				t.Fatal(err)
			}
			repo.ID = repoID
			t.Cleanup(func() {
				for _, q := range []string{
					`DELETE FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`,
					`DELETE FROM aveloxis_data.repos WHERE repo_id = $1`,
				} {
					_, _ = store.Pool().Exec(context.Background(), q, repoID)
				}
			})
			var logs lockedBuffer
			s := New(store, nil, nil, slog.New(slog.NewTextHandler(&logs, nil)), Config{
				Collection: &config.CollectionConfig{RepoCloneDir: clones},
			})

			facadeResult, analysisResult, facadeErr := s.runFacadeAndAnalysis(ctx, repoID, repo)

			if facadeErr == nil || facadeResult != nil || analysisResult != nil {
				t.Fatalf("no clone: facade error %v, facade result %v, analysis result %v; want the error and no results", facadeErr, facadeResult, analysisResult)
			}
			out := logs.String()
			if !strings.Contains(out, "skipping analysis and scorecard — the repository has no clone") {
				t.Errorf("the guard did not say it skips:\n%s", out)
			}
			for _, line := range strings.Split(out, "\n") {
				if strings.Contains(line, "skipping analysis and scorecard") {
					continue
				}
				if strings.Contains(line, "analysis complete") || strings.Contains(line, "analysis failed") || strings.Contains(line, "scorecard") {
					t.Errorf("an analysis or a scorecard ran without a clone: %s", line)
				}
			}
			var result string
			if err := store.Pool().QueryRow(ctx, `SELECT last_attempt_result FROM aveloxis_data.repo_dependency_coverage WHERE repo_id = $1`, repoID).Scan(&result); err != nil || result != model.InventoryAttemptCloneUnavailable {
				t.Errorf("the coverage record's attempt is %q (%v), want %q", result, err, model.InventoryAttemptCloneUnavailable)
			}
		})
	}
}
