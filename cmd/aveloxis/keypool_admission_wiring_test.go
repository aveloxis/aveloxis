// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// TestKeyPoolAdmissionWiring pins the ONE pool constructor's admission
// wiring (2026-09-12, review round): the GitHub pool takes all three
// knobs through their accessors (the single default layer, SR-10); the
// GitLab pool takes the pool-wide ceiling as a backstop and its OWN
// per-key ceiling, never GitHub's — that number is derived from GitHub's
// per-key secondary limits, and applying it to a one-token GitLab fleet
// capped GitLab collection at four concurrent requests across the whole
// worker pool. Since 0.29.338 GitLab's is the one the pool derives for a
// per-minute window (platform.KeyPool.UnifiedBudgetInflightPerKey; its
// behaviour is pinned by TestGitLabPoolStopsBeforeTheBurstLimit).
func TestKeyPoolAdmissionWiring(t *testing.T) {
	src := srctest.Read(t, "cmd/aveloxis/main.go")
	body := srctest.StripGoComments(srctest.FuncBody(t, src, "func loadKeys("))
	for _, needle := range []string{
		"cfg.Collection.GitHubMaxInflightValue()",
		"cfg.Collection.GitHubMaxInflightPerKeyValue()",
		"cfg.Collection.GitHubBudgetForegroundReservePctValue()",
		"gh.SetAdmission(maxInflight, maxPerKey, reservePct)",
		// 0.29.338: the GitLab pool's settings are applied by one function,
		// whose behaviour TestGitLabHourlyCapFromJSONToThePool drives.
		"glPerKey, glPerHour := applyGitLabAdmission(gl, &cfg.Collection)",
		`"max_inflight_per_key", maxPerKey`,
		`"gitlab_max_inflight_per_key", glPerKey`,
		`"gitlab_max_requests_per_hour", glPerHour`,
	} {
		if !strings.Contains(body, needle) {
			t.Errorf("loadKeys must contain %q — the knobs flow through their accessors to the GitHub pool, and the GitLab pool is set by applyGitLabAdmission", needle)
		}
	}
	if strings.Contains(body, "gl.SetAdmission(") || strings.Contains(body, "gl.SetHourlyRequestCap(") {
		t.Error("loadKeys sets the GitLab pool's admission itself; it must go through applyGitLabAdmission, the function the end-to-end test runs")
	}
	gitlab := srctest.StripGoComments(srctest.FuncBody(t, src, "func applyGitLabAdmission("))
	if strings.Contains(gitlab, "GitHubMaxInflightPerKeyValue") {
		t.Error("the GitHub-derived per-key ceiling must not be applied to the GitLab pool")
	}
}

// TestGitLabHourlyCapFromJSONToThePool drives collection.gitlab_max_requests_per_hour
// from the JSON an operator writes to what the pool then does (SR-10): the
// file's value -> the accessor -> applyGitLabAdmission, which loadKeys
// calls -> the number of leases one key is given before it is held.
func TestGitLabHourlyCapFromJSONToThePool(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, tc := range []struct {
		name, json string
		leases     int  // this many are given at once
		thenHeld   bool // and the next is not
		wantHour   int
	}{
		{"a small limit", `{"collection":{"gitlab_max_requests_per_hour":40}}`, 40 - platform.DefaultBuffer, true, 40},
		{"absent: gitlab.com's 5,000", `{}`, 5000 - platform.DefaultBuffer, true, 5000},
		{"zero is the default too", `{"collection":{"gitlab_max_requests_per_hour":0}}`, 5000 - platform.DefaultBuffer, true, 5000},
		{"negative: no hourly cap", `{"collection":{"gitlab_max_requests_per_hour":-1}}`, 6000, false, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg config.Config
			if err := json.Unmarshal([]byte(tc.json), &cfg); err != nil {
				t.Fatal(err)
			}
			gl := platform.NewKeyPool([]string{"gl"}, logger)
			perKey, perHour := applyGitLabAdmission(gl, &cfg.Collection)
			if perHour != tc.wantHour || perKey != platform.DefaultBuffer {
				t.Fatalf("applied per-key ceiling %d and hourly cap %d, want %d and %d", perKey, perHour, platform.DefaultBuffer, tc.wantHour)
			}
			for i := range tc.leases {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_, release, err := gl.Acquire(ctx, platform.ResourceCore)
				cancel()
				if err != nil {
					t.Fatalf("lease %d of %d was not given: %v", i+1, tc.leases, err)
				}
				release()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			_, release, err := gl.Acquire(ctx, platform.ResourceCore)
			cancel()
			if err == nil {
				release()
			}
			if held := err != nil; held != tc.thenHeld {
				t.Errorf("after %d leases the next was held = %v, want %v", tc.leases, held, tc.thenHeld)
			}
		})
	}
}
