// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// v0.27.5 — behavioral tests for the remote-primary/local-backstop
// scorecard orchestration. A fake `scorecard` binary installed on PATH
// drives the real RunScorecard end-to-end (mode order, timeout
// fallback, multi-token env, args); a fake store records the persisted
// rows (mode marker, __overall__ contract, rotate-before-insert); an
// httptest server plays GitHub's /rate_limit for the instrumentation.

package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

const fakeScorecardJSON = `{"score": 5.6, "checks": [` +
	`{"name":"Maintained","score":10,"reason":"ok"},` +
	`{"name":"Code-Review","score":8,"reason":"ok"}]}`

// installFakeScorecard writes an executable shell script named
// `scorecard` into a temp dir prepended to PATH. The script appends its
// argv to args.log and $GITHUB_TOKEN to env.log on every invocation,
// then executes the per-test body (which can branch on "$1" = --repo /
// --local).
func installFakeScorecard(t *testing.T, body string) (argsLog, envLog string) {
	t.Helper()
	dir := t.TempDir()
	argsLog = filepath.Join(dir, "args.log")
	envLog = filepath.Join(dir, "env.log")
	// The guard line comes FIRST, before the log echoes, so the warm-up
	// exec below leaves no trace in either log and runs none of the body.
	script := "#!/bin/sh\n" +
		"[ -n \"$AVELOXIS_WARM_EXEC\" ] && exit 0\n" +
		"echo \"$@\" >> " + argsLog + "\n" +
		"echo \"$GITHUB_TOKEN\" >> " + envLog + "\n" +
		body + "\n"
	scriptPath := filepath.Join(dir, "scorecard")
	if err := os.WriteFile(scriptPath, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	// Warm the script before any timed test uses it. The FIRST exec of a
	// freshly written executable costs ~756 ms on macOS (kernel validation
	// of a new inode); every later exec of the same file costs ~2.9 ms —
	// measured, 260x. TestScorecardRemoteTimeoutFallsBackToLocal gives its
	// remote attempt a 500 ms per-attempt cap, which is SMALLER than that
	// one-time cost, so the attempt was SIGKILLed before /bin/sh ran the
	// script's first line and the invocation went unrecorded. The test
	// then saw one invocation (--local, the second exec, ~3 ms) instead of
	// two and failed — while the fallback logic it was testing worked
	// perfectly. It reproduced on unmodified main under load.
	//
	// Warming here rather than widening the timeout keeps the cap the test
	// is exercising honest: a per-attempt deadline should measure the
	// TOOL, not one-time OS overhead that production never pays per repo
	// (the real scorecard binary is executed thousands of times).
	//
	// The warm uses the env guard, not an argument. v0.29.15 warmed with a
	// sentinel arg and claimed it "matches no branch in any fixture body";
	// TestScorecardTimeoutAttemptIsLogged's body is an unconditional
	// `sleep 30`, so the warm-up itself slept 30 s and that test went from
	// 0.30 s to 30.96 s (round 3, F6). The guard exits before any fixture
	// code runs, whatever the body is — the same mechanism fakeSCC uses.
	warm := exec.Command(scriptPath)
	warm.Env = append(os.Environ(), "AVELOXIS_WARM_EXEC=1")
	_ = warm.Run()

	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return argsLog, envLog
}

func readLines(t *testing.T, path string) []string {
	t.Helper()
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSpace(string(data)), "\n")
}

// fakeScorecardStore records the persist half's calls in order.
type fakeScorecardStore struct {
	mu    sync.Mutex
	calls []string // "rotate" or "insert:<name>:<score>:<mode>"
	// storedMode / storedFound script the stored-mode read inside
	// ReplaceScorecard (the 2026-09-12 partial-never-replaces-complete
	// gate); modeErr makes the whole fused transaction fail.
	storedMode  string
	storedFound bool
	modeErr     error
	// probes counts StoredScorecardMode calls (kept apart from calls, so
	// the persist-order assertions above are unchanged); probeErr makes the
	// read-only probe fail while the persist transaction still works.
	probes   int
	probeErr error
	// probeHook, when set, runs inside the probe and its error is returned
	// (a stop arriving during the probe).
	probeHook func(ctx context.Context) error

	// The failure count (scorecard_backoff_test.go). failures and failedAt
	// are the stored state; clock is the store's clock (nil: time.Now).
	// stateErr, recordErr and clearErr fail the three calls; stateReads,
	// records and clears count them. stateHook, when set, runs inside the
	// read, and failureHook inside the record ("record") and the clear
	// ("clear"): a stop arriving during the call.
	failures    int
	failedAt    time.Time
	clock       func() time.Time
	stateErr    error
	recordErr   error
	clearErr    error
	stateReads  int
	records     int
	clears      int
	stateHook   func()
	failureHook func(op string)
}

func (f *fakeScorecardStore) storeNow() time.Time {
	if f.clock != nil {
		return f.clock()
	}
	return time.Now()
}

// ScorecardFailureState models the read of the stored count.
func (f *fakeScorecardStore) ScorecardFailureState(ctx context.Context, repoID int64) (db.ScorecardFailureState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.stateReads++
	if f.stateHook != nil {
		f.stateHook()
	}
	if f.stateErr != nil {
		return db.ScorecardFailureState{}, f.stateErr
	}
	return db.ScorecardFailureState{Failures: f.failures, LastFailedAt: f.failedAt, Now: f.storeNow()}, nil
}

// RecordScorecardFailure models the store's count-and-stamp.
func (f *fakeScorecardStore) RecordScorecardFailure(ctx context.Context, repoID int64) (db.ScorecardFailureState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records++
	if f.failureHook != nil {
		f.failureHook("record")
	}
	if f.recordErr != nil {
		return db.ScorecardFailureState{}, f.recordErr
	}
	f.failures++
	f.failedAt = f.storeNow()
	return db.ScorecardFailureState{Failures: f.failures, LastFailedAt: f.failedAt, Now: f.failedAt}, nil
}

// ClearScorecardFailures models the store's clear.
func (f *fakeScorecardStore) ClearScorecardFailures(ctx context.Context, repoID int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clears++
	if f.failureHook != nil {
		f.failureHook("clear")
	}
	if f.clearErr != nil {
		return f.clearErr
	}
	f.failures, f.failedAt = 0, time.Time{}
	return nil
}

// failureCalls is how many times each of the three was called.
func (f *fakeScorecardStore) failureCalls() (stateReads, records, clears int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.stateReads, f.records, f.clears
}

// StoredScorecardMode models the read-only probe RunScorecard asks in front
// of every local run: the same stored mode the persist reads.
func (f *fakeScorecardStore) StoredScorecardMode(ctx context.Context, repoID int64) (string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.probes++
	if f.probeHook != nil {
		if err := f.probeHook(ctx); err != nil {
			return "", false, err
		}
	}
	if f.probeErr != nil {
		return "", false, f.probeErr
	}
	return f.storedMode, f.storedFound, nil
}

// ReplaceScorecard models the store's fused transaction (PR #203
// review): the mode read, the policy callback, then rotate + inserts
// only when allowed — recorded in the same "mode"/"rotate"/"insert:…"
// vocabulary the D9 matrix asserts on, so the collector's policy stays
// the thing under test.
func (f *fakeScorecardStore) ReplaceScorecard(ctx context.Context, repoID int64, mode string, rows []db.ScorecardRow, allow func(string, bool) bool) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, "mode")
	if f.modeErr != nil {
		return false, f.modeErr
	}
	if !allow(f.storedMode, f.storedFound) {
		return false, nil
	}
	f.calls = append(f.calls, "rotate")
	for _, r := range rows {
		f.calls = append(f.calls, fmt.Sprintf("insert:%s:%s:%s", r.Name, r.Score, mode))
	}
	return true, nil
}

func (f *fakeScorecardStore) snapshot() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.calls...)
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// TestFakeScorecardIsWarmedBeforeUse pins the fix for a flake that cost a
// full debugging round. installFakeScorecard must execute the fixture once
// before any test times it, and must clear the logs that warm-up writes.
//
// Deleting the warm is silent on an idle machine and fails only under
// load, which is the worst shape a test defect can have — so the property
// is pinned rather than left to a comment. See the measurement in
// installFakeScorecard: 756 ms first exec vs 2.9 ms thereafter, against a
// 500 ms per-attempt cap.
func TestFakeScorecardIsWarmedBeforeUse(t *testing.T) {
	src := srctest.Read(t, "internal/collector/scorecard_modes_test.go")
	body := srctest.StripGoComments(srctest.FuncBody(t, src, "func installFakeScorecard("))

	write := strings.Index(body, "os.WriteFile(scriptPath")
	warm := strings.Index(body, "warm.Run()")
	ret := strings.Index(body, "return argsLog, envLog")
	if write < 0 || ret < 0 {
		t.Fatal("installFakeScorecard's shape moved; re-anchor this pin")
	}
	if warm < 0 {
		t.Fatal("installFakeScorecard must EXECUTE the fixture once before returning — the first exec of a new executable costs ~756 ms, more than the 500 ms per-attempt cap a timed test uses, so the attempt is killed before the script's first line runs")
	}
	if warm < write || warm > ret {
		t.Error("the warm exec must run after the script is written and before the helper returns")
	}
	if !strings.Contains(body[write:warm], `"AVELOXIS_WARM_EXEC=1"`) {
		t.Error("the warm exec must set AVELOXIS_WARM_EXEC — warming with an argument runs the fixture body, and a body that is an unconditional `sleep 30` made the warm-up itself take 30 s")
	}

	// The guard must exit before ANY fixture code, including the log
	// echoes, so the warm-up is invisible to every assertion.
	guard := strings.Index(body, `[ -n \"$AVELOXIS_WARM_EXEC\" ] && exit 0`)
	echo := strings.Index(body, `echo \"$@\"`)
	if guard < 0 {
		t.Fatal("the fixture script must start with the AVELOXIS_WARM_EXEC guard line")
	}
	if echo >= 0 && guard > echo {
		t.Error("the warm guard must precede the log echoes — otherwise the warm-up invocation lands in the args log the tests assert on")
	}
}

func TestScorecardRemotePrimarySucceeds(t *testing.T) {
	argsLog, envLog := installFakeScorecard(t,
		`case "$1" in --repo) printf '%s' '`+fakeScorecardJSON+`';; *) exit 3;; esac`)
	store := &fakeScorecardStore{}

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/augurlabs/augur",
		LocalPath:     t.TempDir(),
		RemotePrimary: true,
		Timeout:       time.Minute,
		GithubToken:   "tok1,tok2",
	}, quietLogger())
	if err != nil {
		t.Fatalf("RunScorecard: %v", err)
	}
	if res == nil || res.Mode != "remote" {
		t.Fatalf("Mode = %v, want remote", res)
	}
	if res.OverallScore != 5.6 {
		t.Errorf("OverallScore = %v, want 5.6", res.OverallScore)
	}

	// Exactly ONE invocation, and it was --repo (remote FIRST — no
	// speculative local run when remote succeeds).
	args := readLines(t, argsLog)
	if len(args) != 1 || !strings.HasPrefix(args[0], "--repo ") {
		t.Errorf("invocations = %v, want exactly one --repo call", args)
	}

	// Multi-token GITHUB_TOKEN reaches the subprocess verbatim.
	env := readLines(t, envLog)
	if len(env) != 1 || env[0] != "tok1,tok2" {
		t.Errorf("GITHUB_TOKEN seen by scorecard = %v, want [tok1,tok2]", env)
	}

	// Persisted: the stored-mode read (the fused transaction reads it
	// on every write, remote included — PR #203 review), rotate, then
	// __overall__ + both checks, all carrying mode=remote.
	calls := store.snapshot()
	if len(calls) != 5 || calls[0] != "mode" || calls[1] != "rotate" {
		t.Fatalf("persist calls = %v, want mode + rotate + 3 inserts", calls)
	}
	calls = calls[1:]
	if calls[1] != "insert:"+db.ScorecardOverallName+":5.6:remote" {
		t.Errorf("overall row = %q, want __overall__ 5.6 mode=remote", calls[1])
	}
	for _, c := range calls[1:] {
		if !strings.HasSuffix(c, ":remote") {
			t.Errorf("row %q missing mode=remote marker", c)
		}
	}
}

func TestScorecardRemoteFailureFallsBackToLocal(t *testing.T) {
	argsLog, _ := installFakeScorecard(t,
		`case "$1" in --repo) exit 1;; --local) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	store := &fakeScorecardStore{}

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/augurlabs/augur",
		LocalPath:     t.TempDir(),
		RemotePrimary: true,
		Timeout:       time.Minute,
		GithubToken:   "tok1",
	}, quietLogger())
	if err != nil {
		t.Fatalf("RunScorecard: %v (11 checks beat none — local backstop must rescue)", err)
	}
	if res.Mode != "local" {
		t.Errorf("Mode = %q, want local (the backstop)", res.Mode)
	}

	// Attempt order: remote first, THEN local.
	args := readLines(t, argsLog)
	if len(args) != 2 ||
		!strings.HasPrefix(args[0], "--repo ") ||
		!strings.HasPrefix(args[1], "--local ") {
		t.Errorf("invocations = %v, want [--repo ..., --local ...]", args)
	}

	// Every persisted row carries mode=local.
	for _, c := range store.snapshot() {
		if strings.HasPrefix(c, "insert:") && !strings.HasSuffix(c, ":local") {
			t.Errorf("row %q missing mode=local marker", c)
		}
	}
}

func TestScorecardRemoteTimeoutFallsBackToLocal(t *testing.T) {
	argsLog, _ := installFakeScorecard(t,
		`case "$1" in --repo) sleep 30;; --local) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	store := &fakeScorecardStore{}

	start := time.Now()
	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/augurlabs/augur",
		LocalPath:     t.TempDir(),
		RemotePrimary: true,
		Timeout:       500 * time.Millisecond,
		GithubToken:   "tok1",
	}, quietLogger())
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("RunScorecard after remote timeout: %v", err)
	}
	if res.Mode != "local" {
		t.Errorf("Mode = %q, want local after remote wall-clock timeout", res.Mode)
	}
	// The per-attempt timeout must have killed the sleeping remote
	// attempt — nowhere near the 30s sleep.
	if elapsed > 10*time.Second {
		t.Errorf("run took %v — the 500ms per-attempt timeout did not fire", elapsed)
	}
	args := readLines(t, argsLog)
	if len(args) != 2 || !strings.HasPrefix(args[0], "--repo ") || !strings.HasPrefix(args[1], "--local ") {
		t.Errorf("invocations = %v, want remote attempt then local fallback", args)
	}
}

func TestScorecardLocalOnlyPlatformNeverRunsRemote(t *testing.T) {
	argsLog, _ := installFakeScorecard(t,
		`printf '%s' '`+fakeScorecardJSON+`'`)
	store := &fakeScorecardStore{}

	// A rate-limit server that must NEVER be hit: local mode makes no
	// instrumented calls, so the probe is skipped entirely.
	var rlHits atomic.Int64
	rl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rlHits.Add(1)
	}))
	defer rl.Close()

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:         "https://gitlab.com/group/project",
		LocalPath:       t.TempDir(),
		RemotePrimary:   false, // GitLab / generic git
		Timeout:         time.Minute,
		GithubToken:     "tok1",
		InstrumentToken: "tok1",
		RateLimitURL:    rl.URL,
	}, quietLogger())
	if err != nil {
		t.Fatalf("RunScorecard: %v", err)
	}
	if res.Mode != "local" {
		t.Errorf("Mode = %q, want local", res.Mode)
	}
	if res.APICalls != 0 {
		t.Errorf("APICalls = %d, want 0 for local mode", res.APICalls)
	}
	args := readLines(t, argsLog)
	if len(args) != 1 || !strings.HasPrefix(args[0], "--local ") {
		t.Errorf("invocations = %v, want exactly one --local call (never --repo on local-only platforms)", args)
	}
	if rlHits.Load() != 0 {
		t.Errorf("rate_limit probe fired %d times on a local-only run; must be 0", rlHits.Load())
	}
}

func TestScorecardLocalOnlyWithoutCloneSkips(t *testing.T) {
	argsLog, _ := installFakeScorecard(t, `exit 7`)
	store := &fakeScorecardStore{}

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://gitlab.com/group/project",
		LocalPath:     "",
		RemotePrimary: false,
		Timeout:       time.Minute,
	}, quietLogger())
	if err != nil || res != nil {
		t.Fatalf("local-only platform without a clone must skip cleanly, got res=%v err=%v", res, err)
	}
	if args := readLines(t, argsLog); len(args) != 0 {
		t.Errorf("scorecard was invoked %v times on a skip path", args)
	}
	if calls := store.snapshot(); len(calls) != 0 {
		t.Errorf("skip path persisted %v", calls)
	}
}

func TestScorecardRemoteOnlyNoCloneReturnsError(t *testing.T) {
	argsLog, _ := installFakeScorecard(t, `case "$1" in --repo) exit 1;; esac`)
	store := &fakeScorecardStore{}

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/augurlabs/augur",
		LocalPath:     "", // e.g. the bulk run-scorecard pass — no clone
		RemotePrimary: true,
		GithubToken:   "tok1", // a lent token: this test drives the REMOTE attempt (an empty loan never runs remote — v0.29.10)
		Timeout:       time.Minute,
	}, quietLogger())
	if err == nil {
		t.Fatal("remote failure with no local backstop must surface the error")
	}
	// The error must come from the remote ATTEMPT, not from the empty-loan
	// refusal — without this the test passed vacuously once tokenless runs
	// stopped reaching remote (v0.29.10).
	if errors.Is(err, ErrScorecardNoToken) {
		t.Fatalf("err = %v: the remote attempt never ran", err)
	}
	if args := readLines(t, argsLog); len(args) != 1 || !strings.HasPrefix(args[0], "--repo ") {
		t.Errorf("invocations = %q, want exactly one --repo attempt", args)
	}
	if res != nil {
		t.Errorf("res = %v, want nil on failure", res)
	}
	if calls := store.snapshot(); len(calls) != 0 {
		t.Errorf("failed run persisted %v — nothing may be written on failure", calls)
	}
}

func TestScorecardInstrumentationCountsAPIDelta(t *testing.T) {
	_, _ = installFakeScorecard(t,
		`case "$1" in --repo) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	store := &fakeScorecardStore{}

	var hits atomic.Int64
	var authSeen atomic.Value
	rl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := hits.Add(1)
		authSeen.Store(r.Header.Get("Authorization"))
		if n == 1 {
			fmt.Fprint(w, `{"resources":{"core":{"used":100},"graphql":{"used":10}}}`)
		} else {
			fmt.Fprint(w, `{"resources":{"core":{"used":132},"graphql":{"used":18}}}`)
		}
	}))
	defer rl.Close()

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:         "https://github.com/augurlabs/augur",
		RemotePrimary:   true,
		Timeout:         time.Minute,
		GithubToken:     "tok1,tok2",
		InstrumentToken: "tok1",
		RateLimitURL:    rl.URL,
	}, quietLogger())
	if err != nil {
		t.Fatalf("RunScorecard: %v", err)
	}
	// (132-100) core + (18-10) graphql = 40.
	if res.APICalls != 40 {
		t.Errorf("APICalls = %d, want 40 (core delta 32 + graphql delta 8)", res.APICalls)
	}
	if got := hits.Load(); got != 2 {
		t.Errorf("rate_limit probed %d times, want exactly 2 (before + after)", got)
	}
	if got, _ := authSeen.Load().(string); got != "token tok1" {
		t.Errorf("probe Authorization = %q, want `token tok1` (the FIRST token)", got)
	}
}

func TestScorecardInstrumentationFailureIsNonFatal(t *testing.T) {
	_, _ = installFakeScorecard(t,
		`case "$1" in --repo) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	store := &fakeScorecardStore{}

	rl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer rl.Close()

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:         "https://github.com/augurlabs/augur",
		RemotePrimary:   true,
		Timeout:         time.Minute,
		GithubToken:     "tok1",
		InstrumentToken: "tok1",
		RateLimitURL:    rl.URL,
	}, quietLogger())
	if err != nil {
		t.Fatalf("a failed rate_limit probe must never sink the run: %v", err)
	}
	if res.Mode != "remote" {
		t.Errorf("Mode = %q, want remote", res.Mode)
	}
	if res.APICalls != -1 {
		t.Errorf("APICalls = %d, want -1 (unknown — probe failed)", res.APICalls)
	}
	if len(store.snapshot()) == 0 {
		t.Error("results must still persist when instrumentation fails")
	}
}

// TestScorecardTokensHelper pins the pool → GITHUB_TOKEN construction:
// 0 = all tokens, N>0 = the N least-borrowed (pool order on a fresh
// pool), nil pool safe — and, since 2026-09-12, that the tokens are
// BORROWED: a second concurrent borrow spreads onto the keys the first
// did not take, and every release returns them.
func TestScorecardTokensHelper(t *testing.T) {
	logger := quietLogger()
	pool := platform.NewKeyPool([]string{"a", "b", "c"}, logger)

	joined, first, release := ScorecardTokens(pool, 0)
	if joined != "a,b,c" || first != "a" {
		t.Errorf("ScorecardTokens(pool, 0) = %q/%q, want a,b,c / a", joined, first)
	}
	release()
	joined, first, release = ScorecardTokens(pool, 2)
	if joined != "a,b" || first != "a" {
		t.Errorf("ScorecardTokens(pool, 2) = %q/%q, want a,b / a", joined, first)
	}
	// While a,b are on loan, a second 2-token borrow must prefer the
	// least-lent key — the accounting the old AllTokens never had.
	joined2, _, release2 := ScorecardTokens(pool, 2)
	if !strings.HasPrefix(joined2, "c,") {
		t.Errorf("second concurrent borrow = %q, want it to lead with the un-lent key c", joined2)
	}
	release2()
	release()
	release() // idempotent
	joined, first, release = ScorecardTokens(pool, 99)
	if joined != "a,b,c" || first != "a" {
		t.Errorf("ScorecardTokens(pool, 99) = %q/%q, want all tokens when N exceeds pool", joined, first)
	}
	release()
	if joined, first, rel := ScorecardTokens(nil, 0); joined != "" || first != "" || rel == nil {
		t.Errorf("ScorecardTokens(nil, 0) = %q/%q, want empty with a non-nil release", joined, first)
	}
	empty := platform.NewKeyPool(nil, logger)
	if joined, first, rel := ScorecardTokens(empty, 0); joined != "" || first != "" || rel == nil {
		t.Errorf("ScorecardTokens(empty, 0) = %q/%q, want empty with a non-nil release", joined, first)
	}
}

// TestScorecardLogSitesUseScrubbedURL pins that RunScorecard's
// user-influenced URL log attributes go through scrubLogValue
// (v0.27.10 defense-in-depth; CodeQL go/log-injection hygiene). The
// raw opts.RepoURL must not appear as a log attribute value.
func TestScorecardLogSitesUseScrubbedURL(t *testing.T) {
	src, err := os.ReadFile("scorecard.go")
	if err != nil {
		t.Fatal(err)
	}
	s := string(src)
	if !strings.Contains(s, "safeRepoURL := scrubLogValue(opts.RepoURL)") {
		t.Error("RunScorecard must scrub opts.RepoURL via scrubLogValue before logging it")
	}
	if strings.Contains(s, `"url", opts.RepoURL`) {
		t.Error("a log site passes raw opts.RepoURL — use safeRepoURL (v0.27.10)")
	}
}
