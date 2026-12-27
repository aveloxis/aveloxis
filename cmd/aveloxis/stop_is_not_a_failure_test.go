// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// A command that is interrupted (Ctrl-C, SIGTERM) has not failed: the work it
// had in flight ends on the cancelled context, and that was logged at WARN
// or ERROR as a failed repository, a failed batch or a failed lookup, and
// counted as one. These tests drive each function that has a seam with a
// context cancelled while its call is in flight, and then with a real
// failure, which must be logged as it always was.

// stopLog is a logger and what it wrote.
type stopLog struct {
	buf bytes.Buffer
	*slog.Logger
}

func newStopLog() *stopLog {
	l := &stopLog{}
	l.Logger = slog.New(slog.NewTextHandler(&l.buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	return l
}

// failures are the WARN and ERROR lines written.
func (l *stopLog) failures() []string {
	var out []string
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if strings.Contains(line, "level=WARN") || strings.Contains(line, "level=ERROR") {
			out = append(out, line)
		}
	}
	return out
}

// has reports whether a line at level carries msg, whole.
func (l *stopLog) has(level, msg string) bool {
	for _, line := range strings.Split(l.buf.String(), "\n") {
		if strings.Contains(line, "level="+level+" ") && strings.Contains(line, fmt.Sprintf("msg=%q", msg)) {
			return true
		}
	}
	return false
}

// stoppingClient answers FetchRepoInfo; with stop set it is the forge
// request an interrupt ends: it cancels the run and returns the context's
// error. With fail set it returns that error and the run goes on.
type stoppingClient struct {
	platform.Client
	stop context.CancelFunc
	fail error
}

func (c *stoppingClient) FetchRepoInfo(ctx context.Context, _, _ string) (*model.RepoInfo, error) {
	if c.stop != nil {
		c.stop()
		return nil, fmt.Errorf("Get \"https://forge.example.invalid\": %w", ctx.Err())
	}
	if c.fail != nil {
		return nil, c.fail
	}
	return &model.RepoInfo{}, nil
}

// stoppingStore serves the sweep's targets; with stop or fail set its write
// ends as stoppingClient's fetch does.
type stoppingStore struct {
	targets []db.RepoMetadataBackfillTarget
	stop    context.CancelFunc
	fail    error
}

func (s *stoppingStore) GetReposForMetadataRefresh(ctx context.Context, after int64, limit int) ([]db.RepoMetadataBackfillTarget, error) {
	var out []db.RepoMetadataBackfillTarget
	for _, t := range s.targets {
		if t.RepoID > after && len(out) < limit {
			out = append(out, t)
		}
	}
	return out, nil
}

func (s *stoppingStore) UpdateRepoMetadata(ctx context.Context, _ int64, _, _ string, _ map[string]int, _ bool, _, _ string, _, _ time.Time, _ bool) error {
	if s.stop != nil {
		s.stop()
		return fmt.Errorf("update repository metadata: %w", ctx.Err())
	}
	return s.fail
}

func metadataTargets(n int) []db.RepoMetadataBackfillTarget {
	var out []db.RepoMetadataBackfillTarget
	for i := 1; i <= n; i++ {
		out = append(out, db.RepoMetadataBackfillTarget{RepoID: int64(i), Owner: "o", Name: fmt.Sprintf("r%d", i),
			PlatformID: int16(model.PlatformGitHub), GitURL: fmt.Sprintf("https://github.com/o/r%d", i)})
	}
	return out
}

// sweepEnds runs a sweep and fails the test if it does not end. A worker that
// left the sweep while repositories were still handed out would hold its
// feeder for ever: the workers leave only on an interrupt, which the feeder
// sees too.
func sweepEnds(t *testing.T, sweep func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- sweep() }()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatal("the sweep did not end within 30s: a worker left it while repositories were still handed out")
		return nil
	}
}

// backfill-repo-metadata interrupted with a repository's fetch, or its
// write, in flight: the repository is not a failed one. It was logged at
// WARN ("metadata refresh failed", "metadata refresh write failed") and
// counted in failed=. It is named at INFO, the resume hint starts below
// it, and the run still ends as interrupted.
func TestMetadataRefreshInterruptedLogsNoFailure(t *testing.T) {
	for name, build := range map[string]func(stop context.CancelFunc) (*stoppingStore, *stoppingClient){
		"a fetch in flight": func(stop context.CancelFunc) (*stoppingStore, *stoppingClient) {
			return &stoppingStore{targets: metadataTargets(3)}, &stoppingClient{stop: stop}
		},
		"a write in flight": func(stop context.CancelFunc) (*stoppingStore, *stoppingClient) {
			return &stoppingStore{targets: metadataTargets(3), stop: stop}, &stoppingClient{}
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			store, client := build(cancel)
			log := newStopLog()
			err := sweepEnds(t, func() error {
				return runBackfillRepoMetadata(ctx, store, client, client, platform.GitLabHints(platform.PublicGitLabAPIBase), log.Logger, 0, 0, 1)
			})
			if err == nil || !strings.Contains(err.Error(), "interrupted") {
				t.Errorf("the run's error is %v; want it to say the run was interrupted", err)
			}
			if failures := log.failures(); len(failures) > 0 {
				t.Errorf("an interrupt was logged as a failure:\n%s", strings.Join(failures, "\n"))
			}
			if !strings.Contains(log.buf.String(), " failed=0 ") {
				t.Errorf("the interrupted repository was counted as failed:\n%s", log.buf.String())
			}
			if !log.has("INFO", "metadata refresh interrupted — this repository was not refreshed") || !strings.Contains(log.buf.String(), "repo_id=1") {
				t.Errorf("the repository the interrupt ended is not named:\n%s", log.buf.String())
			}
		})
	}
}

// A repository whose fetch or write really failed is still logged at WARN in
// the same words, and counted.
func TestMetadataRefreshFailureIsStillLogged(t *testing.T) {
	boom := fmt.Errorf("upstream answered 502: %w", platform.ErrTransient)
	for name, tc := range map[string]struct {
		store  *stoppingStore
		client *stoppingClient
		msg    string
	}{
		"a failed fetch": {&stoppingStore{targets: metadataTargets(2)}, &stoppingClient{fail: boom}, "metadata refresh failed"},
		"a failed write": {&stoppingStore{targets: metadataTargets(2), fail: boom}, &stoppingClient{}, "metadata refresh write failed"},
	} {
		log := newStopLog()
		if err := sweepEnds(t, func() error {
			return runBackfillRepoMetadata(context.Background(), tc.store, tc.client, tc.client, platform.GitLabHints(platform.PublicGitLabAPIBase), log.Logger, 0, 0, 1)
		}); err != nil {
			t.Errorf("%s: the run's error is %v; want nil (a failed repository is counted, the sweep goes on)", name, err)
		}
		if failures := log.failures(); len(failures) != 2 || !log.has("WARN", tc.msg) {
			t.Errorf("%s: want one WARN %q per repository, got:\n%s", name, tc.msg, strings.Join(failures, "\n"))
		}
		if !strings.Contains(log.buf.String(), " failed=2 ") {
			t.Errorf("%s: the failed repositories are not counted:\n%s", name, log.buf.String())
		}
	}
}

// merge-cntrb-collisions interrupted during a batch: not a batch that
// "errored mid-way" (it was logged at ERROR). It is said at INFO with what
// was merged, and the loop returns the same values and the same error.
func TestMergeLoopInterruptedLogsNoFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	calls := 0
	batch := func(ctx context.Context, _ int) (int, []db.CntrbIDCollision, error) {
		calls++
		if calls == 1 {
			return 2, nil, nil
		}
		cancel() // the interrupt arrives during the second batch
		return 1, nil, fmt.Errorf("merge batch: %w", ctx.Err())
	}
	log := newStopLog()
	merged, skipped, left, err := mergeCollisionBatches(ctx, log.Logger, batch, 2, 0)
	if !errors.Is(err, context.Canceled) || merged != 3 || skipped != 0 || left != nil {
		t.Errorf("the loop returned (%d, %d, %v, %v); want what it merged (3) and the cancellation", merged, skipped, left, err)
	}
	if failures := log.failures(); len(failures) > 0 {
		t.Errorf("an interrupt was logged as a failure:\n%s", strings.Join(failures, "\n"))
	}
	if !log.has("INFO", "merge interrupted — partial progress preserved; re-run to continue") || !strings.Contains(log.buf.String(), "total_merged=3") {
		t.Errorf("the interrupt is not said with what was merged:\n%s", log.buf.String())
	}
}

// A batch that really failed is still logged at ERROR in the same words.
func TestMergeLoopFailureIsStillLogged(t *testing.T) {
	boom := fmt.Errorf("merge batch: %w", db.ErrSchemaNotMigrated)
	batch := func(context.Context, int) (int, []db.CntrbIDCollision, error) { return 1, nil, boom }
	log := newStopLog()
	merged, _, _, err := mergeCollisionBatches(context.Background(), log.Logger, batch, 2, 0)
	if !errors.Is(err, boom) || merged != 1 {
		t.Errorf("the loop returned (%d, %v); want 1 and the batch's error", merged, err)
	}
	if failures := log.failures(); len(failures) != 1 || !log.has("ERROR", "batch merge errored mid-way — partial progress preserved") {
		t.Errorf("want the one ERROR line of a failed batch, got:\n%s", strings.Join(failures, "\n"))
	}
}

// unreachableDatabase is a configuration whose server refuses every
// connection at once: nothing listens on port 1 of the loopback address.
func unreachableDatabase() *config.Config {
	return &config.Config{Database: config.DatabaseConfig{Host: "127.0.0.1", Port: 1, User: "nobody", DBName: "nothing", SSLMode: "disable"}}
}

// serve stopped while it reads the server's connection budget, at its start:
// not a budget the server would not give (it was logged at WARN). The pool
// is still sized, from demand alone, and nothing is logged as a failure.
func TestServePoolSizingStoppedLogsNoFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	log := newStopLog()
	ps := decideServePool(ctx, unreachableDatabase(), 4, log.Logger)
	if ps.Size <= 0 || ps.Budget != 0 {
		t.Errorf("the pool sizing of a stopped start is %+v; want a size from demand alone", ps)
	}
	if failures := log.failures(); len(failures) > 0 {
		t.Errorf("a stop was logged as a failure:\n%s", strings.Join(failures, "\n"))
	}
}

// A server that cannot be asked while serve is alive is still logged.
func TestServePoolSizingFailureIsStillLogged(t *testing.T) {
	log := newStopLog()
	ps := decideServePool(context.Background(), unreachableDatabase(), 4, log.Logger)
	if ps.Size <= 0 || ps.Budget != 0 {
		t.Errorf("the pool sizing without a budget is %+v; want a size from demand alone", ps)
	}
	if !log.has("WARN", "server connection budget unavailable — sizing the pool from demand alone") {
		t.Errorf("the unavailable budget is not logged:\n%s", log.buf.String())
	}
}

// Wiring: runCollect builds its own signal context, so a test cannot
// interrupt it. On an interrupt it must change nothing of what it counts and
// returns: every target the interrupt kept from being collected is still a
// failed target with its reason, and the command still exits non-zero. So
// each of its three interrupt guards holds the failure log and nothing else:
// a count or a `continue` moved inside one would let an interrupted run
// exit 0.
func TestRunCollectStillCountsAnInterruptedTarget(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func runCollect("))
	guard := regexp.MustCompile(`if ctx\.Err\(\) == nil \{\s+logger\.(?:Error|Warn)\("([^"]+)"[^\n]*\)\s+\}`)
	var guarded []string
	for _, m := range guard.FindAllStringSubmatch(body, -1) {
		guarded = append(guarded, m[1])
	}
	want := []string{"failed to upsert repo", "last_collected lookup failed — collecting FULL", "collection failed"}
	if strings.Join(guarded, "|") != strings.Join(want, "|") {
		t.Errorf("runCollect's interrupt guards hold %q; want exactly the three failure logs %q, each alone in its guard", guarded, want)
	}
	if n := strings.Count(body, "ctx.Err()"); n != len(want) {
		t.Errorf("runCollect asks its context at %d places; the reviewed count is %d (one guard around each failure log)", n, len(want))
	}
	// Counted outside the guards, in the reviewed order: the failure is
	// recorded whether or not it is logged.
	stored := strings.Index(body, `failed.add(repoURL, "not stored: "+err.Error())`)
	if upsert := strings.Index(body, `logger.Error("failed to upsert repo"`); upsert < 0 || stored < upsert || strings.Contains(body[upsert:stored], "continue") {
		t.Error("a target that could not be stored must be counted after its guarded log and before the loop goes on")
	}
	judged := strings.Index(body, "if reason, bad := collectTargetFailure(err, result); bad {")
	if failedLog := strings.Index(body, `logger.Error("collection failed"`); judged < 0 || failedLog < judged {
		t.Error("a collected target must be judged (collectTargetFailure) before its guarded failure log")
	}
}

// Wiring: two commands build their own signal context and leave their run
// from an interrupt arm, so a test cannot drive the arm. Each arm must still
// end the command on an error: an interrupted run is not a completed one,
// and a script reads the exit status.
func TestInterruptedCommandsStillEndOnAnError(t *testing.T) {
	dedup := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func runDedupRepos("))
	for name, arm := range map[string]string{
		"a batch":             `if ctx\.Err\(\) != nil \{\s+logger\.Info\("dedup interrupted — completed pairs are preserved; re-run to continue",\s+"batch_merged", batchMerged, "total_merged", merged\)\s+return err\s+\}\s+logger\.Error\("batch dedup errored mid-way`,
		"the remaining count": `case rerr != nil && ctx\.Err\(\) != nil:\s+return fmt\.Errorf\("interrupted before the remaining duplicate groups were counted — re-run to verify: %w", rerr\)\s+case rerr != nil:`,
	} {
		if !regexp.MustCompile(arm).MatchString(dedup) {
			t.Errorf("dedup-repos interrupted during %s must leave on the error, ahead of the failure's own arm", name)
		}
	}
	jira := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func backfillJiraIdentitiesCmd("))
	if !regexp.MustCompile(`total, terr := client\.ProjectTotal\(ctx, c\.ProjectKey\)\s+if terr != nil \{\s+if errors\.Is\(terr, context\.Canceled\) \{\s+return fmt\.Errorf\("interrupted after %d issues — rerun; completed work is idempotent", processed\)`).MatchString(jira) {
		t.Error("backfill-jira-identities interrupted during a dry run's project total must leave on the interrupted error, ahead of the project's failure")
	}
}

// The two functions below take the command's store, so they run on a
// database.

func stopTestStore(t *testing.T) *db.PostgresStore {
	t.Helper()
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	store, err := db.NewPostgresStore(context.Background(), dsn, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	return store
}

// serve stopped while it seeds the capacity contact, at its start: not a
// failed seed (it was logged at WARN). A seed that fails while serve is
// alive is still logged, in the same words.
func TestCapacityContactSeedStoppedLogsNoFailure(t *testing.T) {
	store := stopTestStore(t)
	cfg := &config.Config{}
	cfg.Mail.OperatorEmail = "operator@example.org"

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	log := newStopLog()
	seedCapacityContact(ctx, store, cfg, log.Logger)
	if log.buf.Len() != 0 {
		t.Errorf("a stop during the seed wrote to the log: %s", log.buf.String())
	}

	// A real failure: the store is closed under a live context.
	closed, err := db.NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	failing := newStopLog()
	seedCapacityContact(context.Background(), closed, cfg, failing.Logger)
	if failures := failing.failures(); len(failures) != 1 || !failing.has("WARN", "capacity contact not seeded from mail.operator_email") {
		t.Errorf("a failed seed must be logged with its one WARN, got:\n%s", failing.buf.String())
	}
}

// merge-cntrb-collisions interrupted while it counts the pairs it leaves:
// not a failed count (it was logged at WARN). The log line's value says the
// run was interrupted; a count that fails while the run is alive is still
// logged, and says so.
func TestPairsLeftInterruptedLogsNoFailure(t *testing.T) {
	store := stopTestStore(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	log := newStopLog()
	if got := pairsLeft(ctx, store, log.Logger); got != "unknown (interrupted before the count)" {
		t.Errorf("pairsLeft on an interrupted run = %v; want it to say the run was interrupted", got)
	}
	if log.buf.Len() != 0 {
		t.Errorf("an interrupt during the count wrote to the log: %s", log.buf.String())
	}

	closed, err := db.NewPostgresStore(context.Background(), os.Getenv("AVELOXIS_TEST_DB"), slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	if err != nil {
		t.Fatal(err)
	}
	closed.Close()
	failing := newStopLog()
	if got := pairsLeft(context.Background(), closed, failing.Logger); got != "unknown (the count failed; logged)" {
		t.Errorf("pairsLeft with a failed count = %v; want it to say the count failed", got)
	}
	if failures := failing.failures(); len(failures) != 1 || !failing.has("WARN", "could not count the pairs left because the loser is also another account's row") {
		t.Errorf("a failed count must be logged with its one WARN, got:\n%s", failing.buf.String())
	}
}
