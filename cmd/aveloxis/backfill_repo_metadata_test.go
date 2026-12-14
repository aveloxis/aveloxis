// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// backfill-repo-metadata (v0.27.79) — source-contract pins. The
// command exists because the 2026-08-02 production audit found
// repos.forked_from populated on 0 of 94,104 rows (nothing ever
// captured fork status before v0.27.78) and description/language
// carrying real gaps; waiting on each repo's next collection cycle
// (~6-21 days) would have stalled the public launch.

package main

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

func backfillMetaSrc(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("backfill_repo_metadata.go")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestBackfillRepoMetadataRegistered(t *testing.T) {
	b, err := os.ReadFile("main.go")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(b), "backfillRepoMetadataCmd(&cfgPath)") {
		t.Error("backfill-repo-metadata must be registered in main.go's AddCommand block")
	}
}

func TestBackfillRepoMetadataFlags(t *testing.T) {
	src := backfillMetaSrc(t)
	for _, needle := range []string{
		`Use:   "backfill-repo-metadata"`,
		`"limit"`, `"after-repo-id"`, `"workers"`, `"dry-run"`,
	} {
		if !strings.Contains(src, needle) {
			t.Errorf("backfill_repo_metadata.go must contain %s", needle)
		}
	}
}

func TestBackfillRepoMetadataDoesNotMigrate(t *testing.T) {
	// Comment-stripped scan (v0.21.5: only serve and migrate migrate).
	src := backfillMetaSrc(t)
	var code []string
	for line := range strings.SplitSeq(src, "\n") {
		if i := strings.Index(line, "//"); i >= 0 {
			line = line[:i]
		}
		code = append(code, line)
	}
	if strings.Contains(strings.Join(code, "\n"), "store.Migrate(") {
		t.Error("backfill-repo-metadata must NOT call store.Migrate")
	}
}

func TestBackfillRepoMetadataUsesCanonicalWriters(t *testing.T) {
	src := backfillMetaSrc(t)
	// The refresh goes through the SAME reads/writes as Phase 0 — no
	// parallel implementation (reuse-existing-contracts rule).
	for _, needle := range []string{
		"FetchRepoInfo(", "UpdateRepoMetadata(", "info.ForkedFrom()",
		"GetReposForMetadataRefresh(",
	} {
		if !strings.Contains(src, needle) {
			t.Errorf("backfill-repo-metadata must route through %s", needle)
		}
	}
}

func TestGetReposForMetadataRefreshContract(t *testing.T) {
	b, err := os.ReadFile("../../internal/db/repo_metadata.go")
	if err != nil {
		t.Fatal(err)
	}
	src := string(b)
	idx := strings.Index(src, "func (s *PostgresStore) GetReposForMetadataRefresh(")
	if idx < 0 {
		t.Fatal("GetReposForMetadataRefresh must exist")
	}
	body := src[idx:]
	// Keyset pagination (the v0.26.6 lesson: never LIMIT-rescan loops)
	// and forge-backed platforms only (generic git has no API).
	for _, needle := range []string{"repo_id > $1", "ORDER BY repo_id", "platform_id IN (1, 2)"} {
		if !strings.Contains(body[:min(1500, len(body))], needle) {
			t.Errorf("GetReposForMetadataRefresh must use %q", needle)
		}
	}
}

// fakeMetadataRefreshStore serves one page of targets after repo_id 0 and
// records the writes.
type fakeMetadataRefreshStore struct {
	targets []db.RepoMetadataBackfillTarget
	mu      sync.Mutex
	written []int64
}

func (f *fakeMetadataRefreshStore) GetReposForMetadataRefresh(_ context.Context, after int64, limit int) ([]db.RepoMetadataBackfillTarget, error) {
	var out []db.RepoMetadataBackfillTarget
	for _, t := range f.targets {
		if t.RepoID > after && len(out) < limit {
			out = append(out, t)
		}
	}
	return out, nil
}

func (f *fakeMetadataRefreshStore) UpdateRepoMetadata(_ context.Context, repoID int64, _, _ string, _ map[string]int, _ bool, _, _ string, _, _ time.Time, _ bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.written = append(f.written, repoID)
	return nil
}

// fakeRepoInfoClient answers FetchRepoInfo and counts what it was asked.
type fakeRepoInfoClient struct {
	platform.Client
	asked atomic.Int64
}

func (c *fakeRepoInfoClient) FetchRepoInfo(context.Context, string, string) (*model.RepoInfo, error) {
	c.asked.Add(1)
	return &model.RepoInfo{}, nil
}

// An off-instance GitLab row in `aveloxis backfill-repo-metadata` (review
// round 2 of 0.29.296, R2A-4): it was counted as failed with one ERROR line
// per row, every run, while the docs say the backfills skip it and the
// periodic backfill does (skipped_gitlab_off_instance, one line per run).
// It is skipped, never asked, counted apart, and named once per run.
func TestBackfillRepoMetadataSkipsOffInstanceGitLabRowsOnce(t *testing.T) {
	store := &fakeMetadataRefreshStore{targets: []db.RepoMetadataBackfillTarget{
		{RepoID: 1, Owner: "o", Name: "a", PlatformID: int16(model.PlatformGitLab), GitURL: "https://gitlab.example.invalid/o/a"},
		{RepoID: 2, Owner: "o", Name: "b", PlatformID: int16(model.PlatformGitLab), GitURL: "https://gitlab.com/o/b"},
		{RepoID: 3, Owner: "o", Name: "c", PlatformID: int16(model.PlatformGitLab), GitURL: "https://gitlab.example.invalid/o/c"},
		{RepoID: 4, Owner: "o", Name: "d", PlatformID: int16(model.PlatformGitHub), GitURL: "https://github.com/o/d"},
		{RepoID: 5, Owner: "o", Name: "e", PlatformID: int16(model.PlatformGitLab), GitURL: "https://gitlab.example.invalid/o/e"},
	}}
	gh, gl := &fakeRepoInfoClient{}, &fakeRepoInfoClient{}
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := runBackfillRepoMetadata(context.Background(), store, gh, gl, platform.GitLabHints(platform.PublicGitLabAPIBase), logger, 0, 0, 3); err != nil {
		t.Fatal(err)
	}
	if gl.asked.Load() != 1 || gh.asked.Load() != 1 {
		t.Errorf("GitLab asked %d, GitHub asked %d; want 1 and 1 (the off-instance rows are never asked)", gl.asked.Load(), gh.asked.Load())
	}
	if n := strings.Count(logs.String(), "level=ERROR"); n != 1 || !strings.Contains(logs.String(), "not on the configured GitLab instance") {
		t.Errorf("%d ERROR lines; want ONE per run naming the reason:\n%s", n, logs.String())
	}
	var summary string
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "metadata refresh complete") {
			summary = l
		}
	}
	for _, want := range []string{"processed=2", "failed=0", "skipped_gitlab_off_instance=3"} {
		if !strings.Contains(summary, want) {
			t.Errorf("the run's summary lacks %s: %q", want, summary)
		}
	}
}
