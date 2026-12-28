// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestSchedulerCommitResolutionLineCarriesTheHeldCommits (AVELOXIS_TEST_DB;
// 0.30.5): the scheduler's own short line after a job's commit resolution
// says how many of the unresolved commits were not asked about because
// their address holds a fresh "no account" stamp. Driven through
// runCommitResolution as a job drives it, against a GitHub API that fails
// the test if it is asked anything: both the commit lookup and the searches
// go to the scheduler's API base.
func TestSchedulerCommitResolutionLineCarriesTheHeldCommits(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	var logs bytes.Buffer
	lg := slog.New(slog.NewJSONHandler(&logs, nil))
	store, err := db.NewPostgresStore(ctx, dsn, lg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	pool := store.Pool()
	tag := fmt.Sprintf("_avschedhold_%d", time.Now().UnixNano())
	held := "held@" + tag + ".example.invalid"
	var repoID int64
	if err := pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id)
		VALUES ($1, $2, 'r', 1) RETURNING repo_id`, "https://github.com/"+tag+"/r", tag).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.commits WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.unresolved_commit_emails WHERE lower(email) LIKE '%' || $1 || '%'`, tag)
	})
	const commits = 3
	for i := range commits {
		if _, err := pool.Exec(ctx, `INSERT INTO aveloxis_data.commits (repo_id, cmt_commit_hash, cmt_filename, cmt_author_raw_email, cmt_author_email)
			VALUES ($1, $2, 'a.go', $3, $3)`, repoID, fmt.Sprintf("%040x", 0x0305_5c00+i), held); err != nil {
			t.Fatal(err)
		}
	}
	// GitHub answered "no account" for the address a day ago.
	if _, err := pool.Exec(ctx, `INSERT INTO aveloxis_data.unresolved_commit_emails (email, last_tried_at) VALUES ($1, NOW() - INTERVAL '1 day')`, held); err != nil {
		t.Fatal(err)
	}

	var requests atomic.Int64
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	t.Cleanup(api.Close)
	s := &Scheduler{store: store, logger: lg, ghKeys: platform.NewKeyPool([]string{"x"}, lg), ghAPIBase: api.URL,
		cfg: Config{Collection: &config.CollectionConfig{RepoCloneDir: t.TempDir()}}}

	s.runCommitResolution(ctx, repoID, &model.Repo{ID: repoID, Platform: model.PlatformGitHub, Owner: tag, Name: "r"})

	if n := requests.Load(); n != 0 {
		t.Fatalf("the job asked the GitHub API %d time(s) about an address that is held", n)
	}
	// Two lines carry the message: the resolver's full one (its count of
	// API resolutions is "api") and the scheduler's short one
	// ("resolved_api").
	var short []map[string]any
	for _, line := range strings.Split(logs.String(), "\n") {
		var m map[string]any
		if line == "" || json.Unmarshal([]byte(line), &m) != nil || m["msg"] != "commit resolution complete" {
			continue
		}
		if _, ok := m["resolved_api"]; ok {
			short = append(short, m)
		}
	}
	if len(short) != 1 {
		t.Fatalf("want the scheduler's one short line, got %d in:\n%s", len(short), logs.String())
	}
	if got, ok := short[0]["unresolved_cached"].(float64); !ok || got != commits {
		t.Errorf("the scheduler's line has unresolved_cached = %v, want %d: %v", short[0]["unresolved_cached"], commits, short[0])
	}
	if got, _ := short[0]["unresolved"].(float64); got != commits {
		t.Errorf("the scheduler's line has unresolved = %v, want %d", short[0]["unresolved"], commits)
	}
}

// logsTheUnresolvedAddressHold reports whether a function body, its
// comments taken out (comments are not code), calls the collector's start
// line of the hold with the scheduler's logger.
func logsTheUnresolvedAddressHold(body string) bool {
	return srctest.ContainsNormalized(body, "collector.LogUnresolvedAddressHold(s.logger)")
}

// TestSchedulerStartLogsTheUnresolvedAddressHold: the scheduler logs the
// effective hold once, where it starts its other cadences (Run). What the
// line says, and that it is the value the store compares stamps with, is
// collector.TestUnresolvedAddressHoldIsLoggedAsItIsUsed; this holds the
// call in place.
func TestSchedulerStartLogsTheUnresolvedAddressHold(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		want       bool
	}{
		{"the call", "func (s *Scheduler) Run(ctx context.Context) {\n\tcollector.LogUnresolvedAddressHold(s.logger)\n}", true},
		// A form the pin does not read (gofmt never writes it for a call
		// this short): it is not taken for the call, so the test fails
		// loudly and never passes on a guess.
		{"the call broken over lines", "func (s *Scheduler) Run(ctx context.Context) {\n\tcollector.LogUnresolvedAddressHold(\n\t\ts.logger)\n}", false},
		{"only in a comment", "func (s *Scheduler) Run(ctx context.Context) {\n\t// collector.LogUnresolvedAddressHold(s.logger)\n}", false},
		{"another logger", "func (s *Scheduler) Run(ctx context.Context) {\n\tcollector.LogUnresolvedAddressHold(slog.Default())\n}", false},
		{"another function", "func (s *Scheduler) Run(ctx context.Context) {\n\tcollector.LogSomethingElse(s.logger)\n}", false},
		{"no call", "func (s *Scheduler) Run(ctx context.Context) {}", false},
	} {
		if got := logsTheUnresolvedAddressHold(srctest.StripGoComments(tc.body)); got != tc.want {
			t.Errorf("planted %q: %v, want %v", tc.name, got, tc.want)
		}
	}
	if !logsTheUnresolvedAddressHold(srctest.StripGoComments(srctest.PackageFunc(t, "internal/scheduler", "func (s *Scheduler) Run("))) {
		t.Error("Scheduler.Run does not log the commit resolver's hold on unresolved addresses (collector.LogUnresolvedAddressHold(s.logger))")
	}
}
