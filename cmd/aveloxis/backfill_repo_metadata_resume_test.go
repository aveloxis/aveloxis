// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"fmt"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// backfill-repo-metadata's resume hint after an interrupt.
//
// The sweep hands repositories to its workers in repo_id order and resumes
// with `--after-repo-id N`, which takes the repositories above N. The hint
// was the last repository handed out, so a repository whose request the
// interrupt ended, at or below that one, fell behind the hint and the
// resumed run never took it.

// resumeStore serves the sweep's targets and keeps the repositories whose
// metadata was written.
type resumeStore struct {
	mu        sync.Mutex
	targets   []db.RepoMetadataBackfillTarget
	refreshed map[int64]int
	// onWrite, when set, runs inside the write of that repository, before
	// it answers.
	onWrite map[int64]func()
	// stopDuringWrite is the repository whose write the interrupt ends: the
	// write cancels the run and answers with the context's error.
	stopDuringWrite int64
	stop            context.CancelFunc
}

func (s *resumeStore) GetReposForMetadataRefresh(_ context.Context, after int64, limit int) ([]db.RepoMetadataBackfillTarget, error) {
	var out []db.RepoMetadataBackfillTarget
	for _, t := range s.targets {
		if t.RepoID > after && len(out) < limit {
			out = append(out, t)
		}
	}
	return out, nil
}

func (s *resumeStore) UpdateRepoMetadata(ctx context.Context, repoID int64, _, _ string, _ map[string]int, _ bool, _, _ string, _, _ time.Time, _ bool) error {
	if repoID == s.stopDuringWrite && s.stop != nil {
		s.stop()
		return fmt.Errorf("update repository metadata: %w", ctx.Err())
	}
	s.mu.Lock()
	hook := s.onWrite[repoID]
	if s.refreshed == nil {
		s.refreshed = map[int64]int{}
	}
	s.refreshed[repoID]++
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	return nil
}

// missing returns the repositories no run refreshed.
func (s *resumeStore) missing() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []int64
	for _, t := range s.targets {
		if s.refreshed[t.RepoID] == 0 {
			out = append(out, t.RepoID)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

// resumeClient answers FetchRepoInfo by repository name (metadataTargets
// names repository N "rN"). A repository in held is a slow request: it
// answers only when the run is interrupted, with the context's error. The
// one in stopAt is the request during which the interrupt arrives. One in
// failing fails with a forge error while the run goes on.
type resumeClient struct {
	platform.Client
	held    map[string]bool
	stopAt  string
	stop    context.CancelFunc
	failing map[string]bool
	// heldStarted is closed once every held request is in flight.
	heldStarted chan struct{}
	mu          sync.Mutex
	holding     int
}

func (c *resumeClient) FetchRepoInfo(ctx context.Context, _, name string) (*model.RepoInfo, error) {
	switch {
	case c.held[name]:
		c.mu.Lock()
		c.holding++
		if c.holding == len(c.held) && c.heldStarted != nil {
			close(c.heldStarted)
		}
		c.mu.Unlock()
		<-ctx.Done()
		return nil, fmt.Errorf("Get \"https://forge.example.invalid\": %w", ctx.Err())
	case name == c.stopAt:
		if c.heldStarted != nil {
			<-c.heldStarted // the slow requests are in flight when the interrupt arrives
		}
		c.stop()
		return nil, fmt.Errorf("Get \"https://forge.example.invalid\": %w", ctx.Err())
	case c.failing[name]:
		return nil, fmt.Errorf("upstream answered 502: %w", platform.ErrTransient)
	}
	return &model.RepoInfo{}, nil
}

var resumeHintRe = regexp.MustCompile(`--after-repo-id (-?\d+)`)

// resumeHints returns the id the run's error names and the id its summary
// line's resume_hint names.
func resumeHints(t *testing.T, err error, log *stopLog) (inError, inSummary int64) {
	t.Helper()
	read := func(what, text string) int64 {
		m := resumeHintRe.FindStringSubmatch(text)
		if m == nil {
			t.Fatalf("%s names no --after-repo-id: %q", what, text)
		}
		n, perr := strconv.ParseInt(m[1], 10, 64)
		if perr != nil {
			t.Fatal(perr)
		}
		return n
	}
	if err == nil {
		t.Fatal("the run ended without an error; want the interrupted one")
	}
	inError = read("the run's error", err.Error())
	for _, line := range strings.Split(log.buf.String(), "\n") {
		if strings.Contains(line, `msg="metadata refresh complete"`) {
			at := strings.Index(line, "resume_hint=")
			if at < 0 {
				t.Fatalf("the summary line has no resume_hint: %s", line)
			}
			return inError, read("the summary's resume_hint", line[at:])
		}
	}
	t.Fatalf("no summary line was written:\n%s", log.buf.String())
	return 0, 0
}

// An interrupt with repositories in flight: the hint is the id before the
// lowest of them, in the error and in the summary, and the run resumed from
// it refreshes every repository the first run did not.
func TestMetadataRefreshResumeHintTakesTheRepositoriesInFlight(t *testing.T) {
	for _, tc := range []struct {
		name    string
		targets int
		workers int
		held    []string // slow requests, in flight at the interrupt
		stopAt  string   // the request during which the interrupt arrives
		want    int64    // the hint
	}{
		{"one worker, its only request in flight", 3, 1, nil, "r1", 0},
		{"one worker, the interrupt at the third repository", 5, 1, nil, "r3", 2},
		{"three workers, a slow request far below the last one handed out", 9, 3, []string{"r2"}, "r7", 1},
		{"four workers, two slow requests", 12, 4, []string{"r5", "r3"}, "r10", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			store := &resumeStore{targets: metadataTargets(tc.targets)}
			client := &resumeClient{held: map[string]bool{}, stopAt: tc.stopAt, stop: cancel}
			for _, name := range tc.held {
				client.held[name] = true
			}
			if len(tc.held) > 0 {
				client.heldStarted = make(chan struct{})
			}
			log := newStopLog()
			err := sweepEnds(t, func() error {
				return runBackfillRepoMetadata(ctx, store, client, client, platform.GitLabHints(platform.PublicGitLabAPIBase), log.Logger, 0, 0, tc.workers)
			})
			inError, inSummary := resumeHints(t, err, log)
			if inError != tc.want || inSummary != tc.want {
				t.Errorf("the hint is --after-repo-id %d in the error and %d in the summary; want %d, the id before the lowest repository in flight",
					inError, inSummary, tc.want)
			}
			if failures := log.failures(); len(failures) > 0 {
				t.Errorf("the interrupt was logged as a failure:\n%s", strings.Join(failures, "\n"))
			}

			// The resumed run, from the hint the first one gave, with the
			// forge answering.
			resumed := newStopLog()
			if rerr := sweepEnds(t, func() error {
				return runBackfillRepoMetadata(context.Background(), store, &resumeClient{}, &resumeClient{}, platform.GitLabHints(platform.PublicGitLabAPIBase), resumed.Logger, 0, inError, tc.workers)
			}); rerr != nil {
				t.Fatalf("the resumed run: %v", rerr)
			}
			if missing := store.missing(); len(missing) > 0 {
				t.Errorf("resumed from --after-repo-id %d, repositories %v were never refreshed: they were in flight at the interrupt and fell behind the hint", inError, missing)
			}
		})
	}
}

// The interrupt arrives during a repository's write: that repository was not
// refreshed either, and the hint is the id before it.
func TestMetadataRefreshResumeHintTakesARepositoryWhoseWriteWasInFlight(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &resumeStore{targets: metadataTargets(5), stopDuringWrite: 4, stop: cancel}
	log := newStopLog()
	err := sweepEnds(t, func() error {
		return runBackfillRepoMetadata(ctx, store, &resumeClient{}, &resumeClient{}, platform.GitLabHints(platform.PublicGitLabAPIBase), log.Logger, 0, 0, 1)
	})
	inError, inSummary := resumeHints(t, err, log)
	if inError != 3 || inSummary != 3 {
		t.Errorf("the hint is --after-repo-id %d in the error and %d in the summary; want 3, the id before the repository whose write the interrupt ended", inError, inSummary)
	}
	store.stop = nil
	if rerr := sweepEnds(t, func() error {
		return runBackfillRepoMetadata(context.Background(), store, &resumeClient{}, &resumeClient{}, platform.GitLabHints(platform.PublicGitLabAPIBase), newStopLog().Logger, 0, inError, 1)
	}); rerr != nil {
		t.Fatalf("the resumed run: %v", rerr)
	}
	if missing := store.missing(); len(missing) > 0 {
		t.Errorf("resumed from --after-repo-id %d, repositories %v were never refreshed", inError, missing)
	}
}

// An interrupt that ends no repository's request leaves the hint at the last
// repository handed out, as it was: every one up to it was refreshed.
func TestMetadataRefreshResumeHintWithNothingInFlight(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// The interrupt arrives during the last repository's write, which
	// completes.
	store := &resumeStore{targets: metadataTargets(3), onWrite: map[int64]func(){3: cancel}}
	log := newStopLog()
	err := sweepEnds(t, func() error {
		return runBackfillRepoMetadata(ctx, store, &resumeClient{}, &resumeClient{}, platform.GitLabHints(platform.PublicGitLabAPIBase), log.Logger, 0, 0, 1)
	})
	if inError, inSummary := resumeHints(t, err, log); inError != 3 || inSummary != 3 {
		t.Errorf("the hint is --after-repo-id %d in the error and %d in the summary; want 3, the last repository handed out", inError, inSummary)
	}
	if missing := store.missing(); len(missing) > 0 {
		t.Errorf("repositories %v were not refreshed", missing)
	}
}

// A run that is not interrupted names the last repository handed out, and a
// repository that failed does not move the hint: a failure is logged and
// counted, and the hint is for an interrupt.
func TestMetadataRefreshResumeHintIsTheLastRepositoryWithoutAnInterrupt(t *testing.T) {
	store := &resumeStore{targets: metadataTargets(4)}
	log := newStopLog()
	client := &resumeClient{failing: map[string]bool{"r2": true}}
	if err := sweepEnds(t, func() error {
		return runBackfillRepoMetadata(context.Background(), store, client, client, platform.GitLabHints(platform.PublicGitLabAPIBase), log.Logger, 0, 0, 2)
	}); err != nil {
		t.Fatalf("the run's error is %v; want nil", err)
	}
	if !strings.Contains(log.buf.String(), `resume_hint="--after-repo-id 4"`) || !strings.Contains(log.buf.String(), "last_repo_id=4 ") {
		t.Errorf("the summary does not name repository 4 as the last one and the hint:\n%s", log.buf.String())
	}
	if !log.has("WARN", "metadata refresh failed") || !strings.Contains(log.buf.String(), " failed=1 ") {
		t.Errorf("the failed repository is not logged and counted:\n%s", log.buf.String())
	}
}

// An interrupt after a failure: the hint is the id before the lowest
// repository the interrupt ended, not the one that failed.
func TestMetadataRefreshResumeHintIgnoresAFailedRepository(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &resumeStore{targets: metadataTargets(6)}
	client := &resumeClient{failing: map[string]bool{"r2": true}, stopAt: "r5", stop: cancel}
	log := newStopLog()
	err := sweepEnds(t, func() error {
		return runBackfillRepoMetadata(ctx, store, client, client, platform.GitLabHints(platform.PublicGitLabAPIBase), log.Logger, 0, 0, 1)
	})
	if inError, inSummary := resumeHints(t, err, log); inError != 4 || inSummary != 4 {
		t.Errorf("the hint is --after-repo-id %d in the error and %d in the summary; want 4, the id before the repository the interrupt ended", inError, inSummary)
	}
	if !log.has("WARN", "metadata refresh failed") {
		t.Errorf("the failed repository is not logged:\n%s", log.buf.String())
	}
}

// metadataResumeAfter is the rule on its own.
func TestMetadataResumeAfter(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		lastHandedOut, lowestInFlight int64
		want                          int64
	}{
		{"nothing in flight: the last repository handed out", 500, 0, 500},
		{"the lowest in flight is the last handed out", 500, 500, 499},
		{"the lowest in flight is far below it", 500, 12, 11},
		{"the first repository of all", 1, 1, 0},
		{"in flight before it was noted as handed out, the ids not consecutive", 5, 9, 8},
	} {
		if got := metadataResumeAfter(tc.lastHandedOut, tc.lowestInFlight); got != tc.want {
			t.Errorf("%s: resume after %d; want %d", tc.name, got, tc.want)
		}
	}
}
