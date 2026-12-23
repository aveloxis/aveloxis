// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// One rule in front of every local scorecard run. The persist refuses a
// local result over a stored remote set (scorecardReplaceAllowed), so a local
// run over such a set is work thrown away: up to the whole per-attempt
// timeout of a subprocess slot. RunScorecard reaches local mode from four
// arms, and each must ask the store first:
//
//   - a GitHub repository on a deployment whose github.base_url is not public
//     GitHub (remote mode is refused there);
//   - a local-only platform (GitLab, generic git);
//   - a GitHub repository with no usable token lent (every key resting);
//   - a GitHub repository whose remote attempt failed.
//
// These tests drive every arm through RunScorecard with the fake scorecard
// binary and the fake store. Each case names one arm, so a check missing on
// one arm fails that arm's case alone.

package collector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// localArmCase is one way RunScorecard reaches local mode.
type localArmCase struct {
	name string
	// opts builds the arm's options; clone is the retained analysis clone
	// ("" = none).
	opts func(clone string) ScorecardOptions
	// remoteAttempts is how many --repo invocations the arm makes before it
	// turns to local mode.
	remoteAttempts int
	// running is a fragment of the WARN the arm logs when it makes the local
	// run ("" = the arm logs none: local mode is its normal path).
	running string
	// skipped is a fragment of the WARN the arm logs when the run is not
	// made over a stored remote set: it names what led the arm to local mode.
	skipped string
	// noClone is what the arm returns without a clone: the error it must
	// wrap (nil = no error).
	noClone error
	// noCloneIsAFailure marks the arm whose error without a clone is not a
	// named sentinel (the remote attempt's own error).
	noCloneIsAFailure bool
}

// localArmScript is the fake scorecard for every arm: remote mode fails,
// local mode answers.
const localArmScript = `case "$1" in --repo) exit 1;; --local) printf '%s' '` + fakeScorecardJSON + `';; esac`

func scorecardLocalArms() []localArmCase {
	return []localArmCase{
		{
			name: "base URL not public GitHub",
			opts: func(clone string) ScorecardOptions {
				return ScorecardOptions{
					RepoURL: "https://github.com/augurlabs/augur", LocalPath: clone, RemotePrimary: true,
					Timeout: time.Minute, GithubToken: "ghe-secret", APIBaseURL: "https://ghe.example.invalid/api/v3",
				}
			},
			running: "running local mode on the retained clone without it",
			skipped: "github.base_url is not public GitHub",
		},
		{
			name: "local-only platform",
			opts: func(clone string) ScorecardOptions {
				return ScorecardOptions{
					RepoURL: "https://gitlab.com/group/project", LocalPath: clone, RemotePrimary: false,
					Timeout: time.Minute, GithubToken: "tok1",
				}
			},
			skipped: "scorecard local run skipped",
		},
		{
			name: "no usable token",
			opts: func(clone string) ScorecardOptions {
				return ScorecardOptions{
					RepoURL: "https://github.com/augurlabs/augur", LocalPath: clone, RemotePrimary: true,
					Timeout: time.Minute, GithubToken: "",
				}
			},
			running: "running local mode on the retained clone instead of remote",
			skipped: "no usable GitHub token lent",
			noClone: ErrScorecardNoToken,
		},
		{
			name: "after a failed remote attempt",
			opts: func(clone string) ScorecardOptions {
				return ScorecardOptions{
					RepoURL: "https://github.com/augurlabs/augur", LocalPath: clone, RemotePrimary: true,
					Timeout: time.Minute, GithubToken: "tok1",
				}
			},
			remoteAttempts:    1,
			running:           "falling back to local mode",
			skipped:           "scorecard remote attempt failed — local fallback not run",
			noCloneIsAFailure: true,
		},
	}
}

// retainedClone is a git checkout with an origin, as the analysis phase
// leaves one: local mode points the origin at the repository URL before the
// run, and warns when it cannot.
func retainedClone(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for _, args := range [][]string{
		{"init", "--quiet"},
		{"remote", "add", "origin", "/nonexistent/bare.git"},
	} {
		cmd := exec.Command("git", args...)
		cmd.Dir = dir
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
	}
	return dir
}

// warnLogger collects WARN and ERROR lines.
func warnLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})), &buf
}

// localInvocations counts the --local runs in the fake binary's argument log
// and checks that the --repo runs are exactly the arm's own.
func localInvocations(t *testing.T, argsLog string, arm localArmCase) int {
	t.Helper()
	local, remote := 0, 0
	for _, line := range readLines(t, argsLog) {
		switch {
		case strings.HasPrefix(line, "--local "):
			local++
		case strings.HasPrefix(line, "--repo "):
			remote++
		case line != "":
			t.Errorf("unexpected scorecard invocation %q", line)
		}
	}
	if remote != arm.remoteAttempts {
		t.Errorf("--repo invocations = %d, want %d", remote, arm.remoteAttempts)
	}
	return local
}

const remoteSetStoredLine = "a complete remote set is stored"

// A stored remote set: no arm starts the subprocess in local mode, nothing
// is persisted, and the skip is reported under ErrScorecardRemoteSetKept with
// no result. The arm's "running local mode" line is not logged, because no
// local run happened; one line says the run was skipped and why.
func TestScorecardNoArmRunsLocalOverAStoredRemoteSet(t *testing.T) {
	for _, arm := range scorecardLocalArms() {
		t.Run(arm.name, func(t *testing.T) {
			argsLog, _ := installFakeScorecard(t, localArmScript)
			store := &fakeScorecardStore{storedMode: "remote", storedFound: true}
			logger, logs := warnLogger()

			res, err := RunScorecard(context.Background(), store, 42, arm.opts(retainedClone(t)), logger)

			if !errors.Is(err, ErrScorecardRemoteSetKept) {
				t.Fatalf("err = %v, want ErrScorecardRemoteSetKept", err)
			}
			// The skip has one name. ErrScorecardNoToken means "no token and
			// no clone"; here there is a clone and the stored set is the reason.
			if errors.Is(err, ErrScorecardNoToken) {
				t.Errorf("err = %v also wraps ErrScorecardNoToken", err)
			}
			if res != nil {
				t.Errorf("result = %+v, want nil: no run was made, so there is no result to report", res)
			}
			if n := localInvocations(t, argsLog, arm); n != 0 {
				t.Errorf("--local invocations = %d, want 0: the persist would refuse the result", n)
			}
			if calls := store.snapshot(); len(calls) != 0 {
				t.Errorf("persist calls = %v, want none", calls)
			}
			if store.probes != 1 {
				t.Errorf("stored-mode reads = %d, want 1", store.probes)
			}
			if n := strings.Count(logs.String(), remoteSetStoredLine); n != 1 {
				t.Errorf("want exactly one WARN naming the stored remote set, found %d:\n%s", n, logs)
			}
			if !strings.Contains(logs.String(), arm.skipped) {
				t.Errorf("the skip line must say what led to local mode (%q):\n%s", arm.skipped, logs)
			}
			if n := strings.Count(logs.String(), "level=WARN"); n != 1 {
				t.Errorf("want one WARN line for the skip, found %d:\n%s", n, logs)
			}
			if arm.running != "" && strings.Contains(logs.String(), arm.running) {
				t.Errorf("the log says a local run was made (%q), and none was:\n%s", arm.running, logs)
			}
			if !strings.Contains(logs.String(), "repo_id=42") {
				t.Errorf("the skip line must name the repository:\n%s", logs)
			}
		})
	}
}

// A stored local set, or no stored set: a local result is the best
// obtainable one, so every arm runs local mode and writes it. The arm's own
// line says so.
func TestScorecardEveryArmRunsLocalWhenNoRemoteSetIsStored(t *testing.T) {
	for _, arm := range scorecardLocalArms() {
		for _, stored := range []struct {
			name  string
			mode  string
			found bool
		}{{"a local set stored", "local", true}, {"nothing stored", "", false}, {"a set with no mode stored", "", true}} {
			t.Run(arm.name+"/"+stored.name, func(t *testing.T) {
				argsLog, _ := installFakeScorecard(t, localArmScript)
				store := &fakeScorecardStore{storedMode: stored.mode, storedFound: stored.found}
				logger, logs := warnLogger()

				res, err := RunScorecard(context.Background(), store, 42, arm.opts(retainedClone(t)), logger)

				if err != nil || res == nil || res.Mode != "local" || res.Discarded {
					t.Fatalf("res = %+v, err = %v, want a written local result", res, err)
				}
				if n := localInvocations(t, argsLog, arm); n != 1 {
					t.Errorf("--local invocations = %d, want 1", n)
				}
				if store.probes != 1 {
					t.Errorf("stored-mode reads = %d, want 1 (asked once, in front of the local run)", store.probes)
				}
				if strings.Contains(logs.String(), remoteSetStoredLine) {
					t.Errorf("a skip line was logged for a run that was made:\n%s", logs)
				}
				if arm.running != "" && strings.Count(logs.String(), arm.running) != 1 {
					t.Errorf("want the arm's line %q once:\n%s", arm.running, logs)
				}
				if arm.running == "" && logs.Len() != 0 {
					t.Errorf("a local-only platform's ordinary local run logs no WARN:\n%s", logs)
				}
			})
		}
	}
}

// A stored-mode read that fails says nothing about the stored set, so the
// local run is made on every arm and the persist decides under its lock. The
// failure is logged with its error.
func TestScorecardEveryArmRunsLocalWhenTheStoredModeCannotBeRead(t *testing.T) {
	for _, arm := range scorecardLocalArms() {
		for _, probe := range []struct {
			name string
			err  error
		}{
			{"a store error", errors.New("probe: connection reset by peer")},
			// The context is alive: an error that only says "canceled" is a
			// failed read like any other, not a stop.
			{"an error that says canceled while the context is alive", fmt.Errorf("pool: %w", context.Canceled)},
		} {
			t.Run(arm.name+"/"+probe.name, func(t *testing.T) {
				argsLog, _ := installFakeScorecard(t, localArmScript)
				// The persist can still read the stored mode (remote), so it
				// refuses the write: the result comes back marked discarded.
				store := &fakeScorecardStore{storedMode: "remote", storedFound: true, probeErr: probe.err}
				logger, logs := warnLogger()

				res, err := RunScorecard(context.Background(), store, 42, arm.opts(retainedClone(t)), logger)

				if err != nil || res == nil || res.Mode != "local" {
					t.Fatalf("res = %+v, err = %v, want a local result", res, err)
				}
				if !res.Discarded {
					t.Error("the persist refuses local over remote: the result must be marked discarded")
				}
				if n := localInvocations(t, argsLog, arm); n != 1 {
					t.Errorf("--local invocations = %d, want 1: a failed read is not an answer", n)
				}
				for _, c := range store.snapshot() {
					if c == "rotate" || strings.HasPrefix(c, "insert:") {
						t.Fatalf("persist calls = %v: a local run must never replace a stored remote set", store.snapshot())
					}
				}
				if !strings.Contains(logs.String(), "could not be read") || !strings.Contains(logs.String(), probe.err.Error()) {
					t.Errorf("the failed read must be logged with its error:\n%s", logs)
				}
				if strings.Contains(logs.String(), remoteSetStoredLine) {
					t.Errorf("a skip line was logged for a run that was made:\n%s", logs)
				}
			})
		}
	}
}

// A stop that arrives while the store is asked returns the stop on every
// arm: no local run, nothing persisted, and no WARN or ERROR line.
func TestScorecardStopWhileTheStoreIsAskedIsSilentOnEveryArm(t *testing.T) {
	for _, arm := range scorecardLocalArms() {
		t.Run(arm.name, func(t *testing.T) {
			argsLog, _ := installFakeScorecard(t, localArmScript)
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			// A local set is stored: without the stop the local run would be made.
			store := &fakeScorecardStore{storedMode: "local", storedFound: true,
				probeHook: func(pctx context.Context) error { cancel(); return pctx.Err() }}
			logger, logs := warnLogger()

			res, err := RunScorecard(ctx, store, 42, arm.opts(retainedClone(t)), logger)

			if !errors.Is(err, context.Canceled) || res != nil {
				t.Fatalf("res = %+v, err = %v, want nil and context.Canceled", res, err)
			}
			if errors.Is(err, ErrScorecardRemoteSetKept) {
				t.Errorf("err = %v: a stop is not a skip", err)
			}
			if n := localInvocations(t, argsLog, arm); n != 0 {
				t.Errorf("--local invocations = %d, want 0 after a stop", n)
			}
			if calls := store.snapshot(); len(calls) != 0 {
				t.Errorf("persist calls = %v, want none", calls)
			}
			if logs.Len() != 0 {
				t.Errorf("a stop logs no WARN or ERROR:\n%s", logs)
			}
		})
	}
}

// Without a clone no local run is possible, so the store is not asked and
// each arm answers as it did before the rule: a skip, a named refusal, or the
// remote attempt's own error.
func TestScorecardWithoutACloneNoArmAsksTheStore(t *testing.T) {
	for _, arm := range scorecardLocalArms() {
		t.Run(arm.name, func(t *testing.T) {
			argsLog, _ := installFakeScorecard(t, localArmScript)
			// A stored remote set must not turn "no clone" into the skip.
			store := &fakeScorecardStore{storedMode: "remote", storedFound: true}
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))

			res, err := RunScorecard(context.Background(), store, 42, arm.opts(""), logger)

			if res != nil {
				t.Errorf("result = %+v, want nil", res)
			}
			if errors.Is(err, ErrScorecardRemoteSetKept) {
				t.Errorf("err = %v: no local run was possible, so none was skipped", err)
			}
			switch {
			case arm.noCloneIsAFailure:
				if err == nil {
					t.Error("the failed remote attempt's error must surface")
				}
			case arm.noClone != nil:
				if !errors.Is(err, arm.noClone) {
					t.Errorf("err = %v, want %v", err, arm.noClone)
				}
			default:
				if err != nil {
					t.Errorf("err = %v, want nil", err)
				}
			}
			if n := localInvocations(t, argsLog, arm); n != 0 {
				t.Errorf("--local invocations = %d, want 0", n)
			}
			if store.probes != 0 {
				t.Errorf("stored-mode reads = %d, want 0: there is no local run to decide", store.probes)
			}
			// No local run was made and none was skipped over a stored set:
			// the log claims neither.
			for _, wrong := range []string{"running local mode", "falling back to local mode", "running OpenSSF Scorecard (local mode)", remoteSetStoredLine} {
				if strings.Contains(logs.String(), wrong) {
					t.Errorf("the log says %q, which did not happen:\n%s", wrong, &logs)
				}
			}
			if !arm.noCloneIsAFailure && !strings.Contains(logs.String(), "repo_id=42") {
				t.Errorf("the arm must log why nothing ran:\n%s", &logs)
			}
		})
	}
}

// The skip after a failed remote attempt keeps what it reported before the
// rule moved: the WARN the upgrade notes quote, the remote attempt's error
// wrapped beside the sentinel, and the attempt's measured API spend on the
// WARN (no result carries it to the phase line).
func TestScorecardSkipAfterAFailedRemoteAttemptReportsTheAttempt(t *testing.T) {
	installFakeScorecard(t, `case "$1" in --repo) echo "remote is unhappy" >&2; exit 1;; --local) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	store := &fakeScorecardStore{storedMode: "remote", storedFound: true}
	var hits atomic.Int64
	rl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			fmt.Fprint(w, `{"resources":{"core":{"used":100,"reset":1800000000},"graphql":{"used":10,"reset":1800000000}}}`)
		} else {
			fmt.Fprint(w, `{"resources":{"core":{"used":132,"reset":1800000000},"graphql":{"used":18,"reset":1800000000}}}`)
		}
	}))
	defer rl.Close()
	logger, logs := warnLogger()

	_, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL: "https://github.com/augurlabs/augur", LocalPath: retainedClone(t), RemotePrimary: true,
		Timeout: time.Minute, GithubToken: "tok1", InstrumentToken: "tok1", RateLimitURL: rl.URL,
	}, logger)

	if !errors.Is(err, ErrScorecardRemoteSetKept) {
		t.Fatalf("err = %v, want ErrScorecardRemoteSetKept", err)
	}
	if !strings.Contains(err.Error(), "remote is unhappy") {
		t.Errorf("err = %v, want the remote attempt's error beside the sentinel", err)
	}
	for _, want := range []string{
		"scorecard remote attempt failed — local fallback not run",
		"remote is unhappy",
		// (132-100) core + (18-10) graphql.
		"api_calls_used=40",
		"api_calls_basis=" + ScorecardAPICallsBasis,
	} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("the skip line is missing %q:\n%s", want, logs)
		}
	}
}

// When the local fallback is made and fails too, the error names both
// attempts.
func TestScorecardFallbackFailureNamesBothAttempts(t *testing.T) {
	installFakeScorecard(t, `case "$1" in --repo) echo "remote is unhappy" >&2; exit 1;; --local) echo "local is unhappy" >&2; exit 1;; esac`)
	store := &fakeScorecardStore{}

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL: "https://github.com/augurlabs/augur", LocalPath: t.TempDir(), RemotePrimary: true,
		Timeout: time.Minute, GithubToken: "tok1",
	}, quietLogger())

	if err == nil || res != nil {
		t.Fatalf("res = %+v, err = %v, want an error and no result", res, err)
	}
	if errors.Is(err, ErrScorecardRemoteSetKept) {
		t.Errorf("err = %v: a failed local run is a failure, not the skip", err)
	}
	for _, want := range []string{"remote is unhappy", "local is unhappy", "local fallback also failed"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v, missing %q", err, want)
		}
	}
	if calls := store.snapshot(); len(calls) != 0 {
		t.Errorf("persist calls = %v, want none", calls)
	}
}

// A local fallback that is made and written reports the failed remote
// attempt's measured API spend on its result: the phase line reads it there.
// The other arms make no instrumented calls and report 0.
func TestScorecardFallbackResultCarriesTheFailedAttemptsSpend(t *testing.T) {
	installFakeScorecard(t, localArmScript)
	store := &fakeScorecardStore{}
	var hits atomic.Int64
	rl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits.Add(1) == 1 {
			fmt.Fprint(w, `{"resources":{"core":{"used":100,"reset":1800000000},"graphql":{"used":10,"reset":1800000000}}}`)
		} else {
			fmt.Fprint(w, `{"resources":{"core":{"used":132,"reset":1800000000},"graphql":{"used":18,"reset":1800000000}}}`)
		}
	}))
	defer rl.Close()

	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL: "https://github.com/augurlabs/augur", LocalPath: retainedClone(t), RemotePrimary: true,
		Timeout: time.Minute, GithubToken: "tok1", InstrumentToken: "tok1", RateLimitURL: rl.URL,
	}, quietLogger())

	if err != nil || res == nil || res.Mode != "local" {
		t.Fatalf("res = %+v, err = %v, want a local result", res, err)
	}
	// (132-100) core + (18-10) graphql, spent by the remote attempt.
	if res.APICalls != 40 {
		t.Errorf("APICalls = %d, want 40", res.APICalls)
	}

	for _, arm := range scorecardLocalArms() {
		if arm.remoteAttempts != 0 {
			continue
		}
		t.Run(arm.name, func(t *testing.T) {
			installFakeScorecard(t, localArmScript)
			opts := arm.opts(retainedClone(t))
			opts.InstrumentToken, opts.RateLimitURL = "tok1", rl.URL
			before := hits.Load()
			res, err := RunScorecard(context.Background(), &fakeScorecardStore{}, 42, opts, quietLogger())
			if err != nil || res == nil || res.APICalls != 0 {
				t.Fatalf("res = %+v, err = %v, want a local result with APICalls 0", res, err)
			}
			if hits.Load() != before {
				t.Errorf("the rate-limit endpoint was read %d times on an arm that makes no remote attempt", hits.Load()-before)
			}
		})
	}
}
