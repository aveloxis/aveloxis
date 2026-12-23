// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scheduler

// The scorecard phase and the wait that follows timed-out runs, through
// runScorecardPhase with the real store and a stand-in scorecard binary.
// What makes a run count, and the count itself, are driven in the
// collector's scorecard_backoff tests; here the phase reads the stored
// count before anything else and skips or runs.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
)

// standInScorecard puts an executable named scorecard first on PATH. It
// appends its arguments to the returned log and prints a small report.
func standInScorecard(t *testing.T) (argsLog string) {
	t.Helper()
	dir := t.TempDir()
	argsLog = filepath.Join(dir, "args.log")
	script := "#!/bin/sh\n" +
		"echo \"$@\" >> " + argsLog + "\n" +
		`printf '%s' '{"score": 5.6, "checks": [{"name":"Maintained","score":10,"reason":"ok"}]}'` + "\n"
	if err := os.WriteFile(filepath.Join(dir, "scorecard"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return argsLog
}

// scorecardRuns is how many times the stand-in was started.
func scorecardRuns(t *testing.T, argsLog string) int {
	t.Helper()
	data, err := os.ReadFile(argsLog)
	if os.IsNotExist(err) {
		return 0
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Count(string(data), "\n")
}

// analysisClone is a git checkout with an origin, as the analysis phase
// leaves one for the scorecard phase, which removes it.
func analysisClone(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "clone")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{{"init", "--quiet"}, {"remote", "add", "origin", "/nonexistent/bare.git"}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	return dir
}

// scorecardPhaseRepo is a generic-git repository (local mode only, so no
// forge token is needed) with its rows removed at the end.
func scorecardPhaseRepo(t *testing.T, store *db.PostgresStore, slug string) *model.Repo {
	t.Helper()
	ctx := context.Background()
	name := fmt.Sprintf("%s%d", slug, time.Now().UnixNano())
	repo := &model.Repo{Platform: model.PlatformGenericGit, Owner: "_avscphase", Name: name,
		GitURL: "https://git.example.invalid/_avscphase/" + name + ".git"}
	id, err := store.UpsertRepo(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	repo.ID = id
	t.Cleanup(func() {
		for _, q := range []string{
			`DELETE FROM aveloxis_data.repo_deps_scorecard_history WHERE repo_id = $1`,
			`DELETE FROM aveloxis_data.repo_deps_scorecard WHERE repo_id = $1`,
			`DELETE FROM aveloxis_data.repos WHERE repo_id = $1`,
		} {
			if _, err := store.Pool().Exec(context.Background(), q, id); err != nil {
				t.Logf("cleanup: %v", err)
			}
		}
	})
	return repo
}

// seedScorecardFailures stores a count whose last failure ended age ago.
func seedScorecardFailures(t *testing.T, store *db.PostgresStore, repoID int64, failures int, age time.Duration) {
	t.Helper()
	if _, err := store.Pool().Exec(context.Background(), `
		UPDATE aveloxis_data.repos
		SET scorecard_failed_attempts = $2, scorecard_last_failed_at = NOW() - make_interval(secs => $3)
		WHERE repo_id = $1`, repoID, failures, age.Seconds()); err != nil {
		t.Fatal(err)
	}
}

func storedScorecardFailures(t *testing.T, store *db.PostgresStore, repoID int64) (failures int, failedAt *time.Time) {
	t.Helper()
	if err := store.Pool().QueryRow(context.Background(), `
		SELECT COALESCE(scorecard_failed_attempts, 0), scorecard_last_failed_at
		FROM aveloxis_data.repos WHERE repo_id = $1`, repoID).Scan(&failures, &failedAt); err != nil {
		t.Fatal(err)
	}
	return failures, failedAt
}

func scorecardPhaseStore(t *testing.T) *db.PostgresStore {
	t.Helper()
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	store, err := db.NewPostgresStore(context.Background(), dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

// phaseLineOf is the "scorecard phase complete" line of logs, or "".
func phaseLineOf(logs string) string {
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, `msg="scorecard phase complete"`) {
			return l
		}
	}
	return ""
}

// A repository inside its wait: the phase starts nothing. It takes no
// subprocess slot, borrows no token, does not run scorecard, and logs one
// INFO phase line with skip_reason=backoff, the count and the time of the
// next attempt. No WARN: a waiting repository is the steady state. The
// retained clone is removed all the same.
func TestScorecardPhaseSkipsARepositoryInsideItsWait(t *testing.T) {
	store := scorecardPhaseStore(t)
	argsLog := standInScorecard(t)
	repo := scorecardPhaseRepo(t, store, "wait")
	// Two timed-out runs in a row, the last an hour ago: with the default
	// cycle of one day the wait is four days.
	seedScorecardFailures(t, store, repo.ID, 2, time.Hour)

	var logs lockedBuffer
	coll := config.DefaultConfig().Collection
	coll.ScorecardMaxConcurrent = 1
	s := New(store, nil, nil, slog.New(slog.NewTextHandler(&logs, nil)), Config{Collection: &coll})
	// Every subprocess slot is taken: a phase that queued for one would
	// never return.
	s.scorecardSem <- struct{}{}

	clone := analysisClone(t)
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.runScorecardPhase(context.Background(), repo.ID, repo, clone)
	}()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("the phase of a waiting repository queued for a subprocess slot; it must skip before the slot")
	}

	if n := scorecardRuns(t, argsLog); n != 0 {
		t.Errorf("scorecard was started %d times for a repository inside its wait", n)
	}
	out := logs.String()
	line := phaseLineOf(out)
	for _, want := range []string{"level=INFO", fmt.Sprintf("repo_id=%d", repo.ID), "ok=false", "mode=none", "written=false", "skip_reason=backoff", "failed_attempts=2", "slot_wait=0s"} {
		if !strings.Contains(line, want) {
			t.Errorf("the phase line lacks %q:\n%s", want, out)
		}
	}
	// next_attempt_at is the stored failure time plus four cycles.
	_, failedAt := storedScorecardFailures(t, store, repo.ID)
	m := regexp.MustCompile(`next_attempt_at=(\S+)`).FindStringSubmatch(line)
	if m == nil || failedAt == nil {
		t.Fatalf("no next_attempt_at on the phase line (stored failure time %v):\n%s", failedAt, out)
	}
	next, err := time.Parse(time.RFC3339Nano, m[1])
	if err != nil {
		t.Fatalf("next_attempt_at %q: %v", m[1], err)
	}
	if want := failedAt.Add(4 * 24 * time.Hour); next.Sub(want).Abs() > time.Millisecond {
		t.Errorf("next_attempt_at = %v, want the stored failure time plus four days (%v)", next, want)
	}
	for _, l := range strings.Split(out, "\n") {
		if strings.Contains(l, "level=WARN") || strings.Contains(l, "level=ERROR") {
			t.Errorf("a skipped cycle logged above INFO: %s", l)
		}
		if strings.Contains(l, `msg="scorecard tokens"`) || strings.Contains(l, `msg="scorecard attempt"`) {
			t.Errorf("a skipped cycle borrowed tokens or made an attempt: %s", l)
		}
	}
	if failures, _ := storedScorecardFailures(t, store, repo.ID); failures != 2 {
		t.Errorf("the skip changed the stored count to %d", failures)
	}
	if _, err := os.Stat(clone); !os.IsNotExist(err) {
		t.Errorf("the retained analysis clone was not removed on the skip (stat: %v)", err)
	}
}

// Once the wait has passed the phase runs scorecard again, and the stored
// result clears the count.
func TestScorecardPhaseRunsAgainOnceTheWaitHasPassed(t *testing.T) {
	store := scorecardPhaseStore(t)
	argsLog := standInScorecard(t)
	repo := scorecardPhaseRepo(t, store, "passed")
	// Two in a row, the last four days and a minute ago: the four-day wait
	// is over.
	seedScorecardFailures(t, store, repo.ID, 2, 4*24*time.Hour+time.Minute)

	var logs lockedBuffer
	coll := config.DefaultConfig().Collection
	s := New(store, nil, nil, slog.New(slog.NewTextHandler(&logs, nil)), Config{Collection: &coll})
	s.runScorecardPhase(context.Background(), repo.ID, repo, analysisClone(t))

	if n := scorecardRuns(t, argsLog); n != 1 {
		t.Fatalf("scorecard was started %d times after the wait had passed, want once:\n%s", n, logs.String())
	}
	line := phaseLineOf(logs.String())
	for _, want := range []string{"ok=true", "mode=local", "written=true", `skip_reason=""`} {
		if !strings.Contains(line, want) {
			t.Errorf("the phase line lacks %q:\n%s", want, logs.String())
		}
	}
	if strings.Contains(line, "failed_attempts") || strings.Contains(line, "next_attempt_at") {
		t.Errorf("a phase that ran carries the skip's fields:\n%s", line)
	}
	if failures, failedAt := storedScorecardFailures(t, store, repo.ID); failures != 0 || failedAt != nil {
		t.Errorf("after a stored result the count is %d (last failure %v), want none", failures, failedAt)
	}
}

// The wait is measured in the configured collection cycle, from the JSON
// value to the phase's behaviour: one timed-out run two days ago is inside
// the wait of a weekly cycle and past the wait of the default daily one.
func TestScorecardPhaseWaitFollowsDaysUntilRecollect(t *testing.T) {
	store := scorecardPhaseStore(t)
	for _, tc := range []struct {
		name     string
		json     string
		wantRuns int
	}{
		{"a weekly cycle", `{"collection": {"days_until_recollect": 7}}`, 0},
		{"the default cycle of one day", `{}`, 1},
		{"a cycle of two days", `{"collection": {"days_until_recollect": 2}}`, 1},
		{"a cycle of three days", `{"collection": {"days_until_recollect": 3}}`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// As config.Load builds it: the defaults, then the file.
			cfg := config.DefaultConfig()
			if err := json.Unmarshal([]byte(tc.json), cfg); err != nil {
				t.Fatal(err)
			}
			argsLog := standInScorecard(t)
			repo := scorecardPhaseRepo(t, store, "cycle")
			seedScorecardFailures(t, store, repo.ID, 1, 2*24*time.Hour+time.Minute)

			var logs lockedBuffer
			s := New(store, nil, nil, slog.New(slog.NewTextHandler(&logs, nil)), Config{Collection: &cfg.Collection})
			s.runScorecardPhase(context.Background(), repo.ID, repo, analysisClone(t))

			if n := scorecardRuns(t, argsLog); n != tc.wantRuns {
				t.Errorf("scorecard was started %d times, want %d:\n%s", n, tc.wantRuns, logs.String())
			}
			skipped := strings.Contains(phaseLineOf(logs.String()), "skip_reason=backoff")
			if skipped != (tc.wantRuns == 0) {
				t.Errorf("skip_reason=backoff on the phase line: %v, want %v:\n%s", skipped, tc.wantRuns == 0, logs.String())
			}
		})
	}
}

// A count that cannot be read is logged, and the phase runs scorecard as if
// there were none.
func TestScorecardPhaseRunsWhenTheCountCannotBeRead(t *testing.T) {
	seedStore := scorecardPhaseStore(t)
	argsLog := standInScorecard(t)
	repo := scorecardPhaseRepo(t, seedStore, "unread")
	seedScorecardFailures(t, seedStore, repo.ID, 3, time.Minute) // inside its wait, were it read

	// The scheduler's own store has a closed pool: every read fails.
	closed, err := db.NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()

	var logs lockedBuffer
	coll := config.DefaultConfig().Collection
	s := New(closed, nil, nil, slog.New(slog.NewTextHandler(&logs, nil)), Config{Collection: &coll})
	s.runScorecardPhase(context.Background(), repo.ID, repo, analysisClone(t))

	out := logs.String()
	if !strings.Contains(out, "the failure count could not be read") || !strings.Contains(out, fmt.Sprintf("repo_id=%d", repo.ID)) {
		t.Errorf("the failed read was not logged with its repository:\n%s", out)
	}
	if n := scorecardRuns(t, argsLog); n != 1 {
		t.Errorf("scorecard was started %d times after a failed read, want once (one more attempt is the safe side):\n%s", n, out)
	}
	if strings.Contains(phaseLineOf(out), "skip_reason=backoff") {
		t.Errorf("a failed read was taken as a wait:\n%s", out)
	}
}

// A stop while the count is read starts nothing and reports nothing.
func TestScorecardPhaseStopBeforeTheCountIsReadStartsNothing(t *testing.T) {
	store := scorecardPhaseStore(t)
	argsLog := standInScorecard(t)
	repo := scorecardPhaseRepo(t, store, "stop")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var logs lockedBuffer
	coll := config.DefaultConfig().Collection
	s := New(store, nil, nil, slog.New(slog.NewTextHandler(&logs, nil)), Config{Collection: &coll})
	s.runScorecardPhase(ctx, repo.ID, repo, analysisClone(t))

	if n := scorecardRuns(t, argsLog); n != 0 {
		t.Errorf("scorecard was started %d times on a stopped job", n)
	}
	for _, l := range strings.Split(logs.String(), "\n") {
		if strings.Contains(l, "scorecard phase complete") || strings.Contains(l, "level=WARN") || strings.Contains(l, "level=ERROR") {
			t.Errorf("a stop was reported: %s", l)
		}
	}
}
