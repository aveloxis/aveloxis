// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// The scorecard failure count. A run in which an attempt ended at its time
// limit, with no rate-limit wait announced by scorecard and with nothing
// stored, adds one to the repository's count; a stored result clears it; the
// collection job's phase waits the square of the count times one collection
// cycle, at most the tool update interval, before it tries again.
//
// Measured on a production fleet over 20 hours (22,901 scorecard phases): 19
// repositories ended at the 15-minute limit in remote mode and then again in
// local mode, with nothing written by scorecard, at every collection cycle:
// 30 worker-minutes each per cycle, 9.5 of the 12.25 hours that scorecard
// attempts spent at the limit. Six more attempts ended at the limit because
// scorecard itself slept out a rate-limit reset on a lent key, which says
// nothing about the repository.

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

const (
	day = 24 * time.Hour

	// The lines the failure count logs.
	scorecardCountedLine      = "scorecard ran into its time limit and stored nothing"
	scorecardNotCountedLine   = "could not be counted"
	scorecardNotClearedLine   = "the failure count could not be cleared"
	scorecardCountUnreadLine  = "the failure count could not be read"
	scorecardBackoffTestLimit = 500 * time.Millisecond

	scriptSleeps       = `sleep 30`
	scriptFailsQuickly = `echo "boom" >&2; exit 1`
	scriptSucceeds     = `printf '%s' '` + fakeScorecardJSON + `'`
)

// scriptByMode is a fake scorecard that does one thing in remote mode and
// another in local mode.
func scriptByMode(remote, local string) string {
	return "case \"$1\" in\n--repo) " + remote + " ;;\n--local) " + local + " ;;\nesac"
}

// scriptAnnouncesAWaitThenSleeps writes scorecard's own rate-limit wait
// line and sleeps past the attempt's limit, as a run does whose lent key is
// refused until a reset later than the limit.
const scriptAnnouncesAWaitThenSleeps = `echo '` + scorecardPrimaryWaitLine + `' >&2; sleep 30`

// infoLogger collects every line from INFO up.
func infoLogger() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), &buf
}

// logLine is the one log line holding needle, or "".
func logLine(logs, needle string) string {
	for _, l := range strings.Split(logs, "\n") {
		if strings.Contains(l, needle) {
			return l
		}
	}
	return ""
}

func TestScorecardVerdict(t *testing.T) {
	kept := &ScorecardResult{Mode: "remote"}
	discarded := &ScorecardResult{Mode: "local", Discarded: true}
	timedOut := func(mode string, waits int) scorecardAttempt {
		return scorecardAttempt{Mode: mode, TimedOut: true, RateLimitWaits: waits}
	}
	failed := func(mode string, waits int) scorecardAttempt {
		return scorecardAttempt{Mode: mode, RateLimitWaits: waits}
	}
	ok := func(mode string) scorecardAttempt {
		return scorecardAttempt{Mode: mode, Report: &scorecardOutput{}}
	}
	for _, tc := range []struct {
		name      string
		result    *ScorecardResult
		attempts  []scorecardAttempt
		want      scorecardVerdict
		wantModes string
	}{
		{"nothing ran", nil, nil, scorecardNothingToCount, ""},
		{"a remote result stored", kept, []scorecardAttempt{ok("remote")}, scorecardResultKept, ""},
		{"remote ended at its limit, the local result was stored", &ScorecardResult{Mode: "local"}, []scorecardAttempt{timedOut("remote", 0), ok("local")}, scorecardResultKept, ""},
		{"a result produced and not stored, no limit reached", discarded, []scorecardAttempt{failed("remote", 0), ok("local")}, scorecardNothingToCount, ""},
		{"remote ended at its limit, the local result was not stored", discarded, []scorecardAttempt{timedOut("remote", 0), ok("local")}, scorecardTimedOut, "remote"},
		{"remote ended at its limit, no local run", nil, []scorecardAttempt{timedOut("remote", 0)}, scorecardTimedOut, "remote"},
		{"both ended at their limits", nil, []scorecardAttempt{timedOut("remote", 0), timedOut("local", 0)}, scorecardTimedOut, "remote,local"},
		{"local-only ended at its limit", nil, []scorecardAttempt{timedOut("local", 0)}, scorecardTimedOut, "local"},
		{"remote failed quickly, local ended at its limit", nil, []scorecardAttempt{failed("remote", 0), timedOut("local", 0)}, scorecardTimedOut, "local"},
		{"remote ended at its limit, local failed quickly", nil, []scorecardAttempt{timedOut("remote", 0), failed("local", 0)}, scorecardTimedOut, "remote"},
		{"both failed quickly", nil, []scorecardAttempt{failed("remote", 0), failed("local", 0)}, scorecardNothingToCount, ""},
		{"remote ended at its limit after announcing a wait", nil, []scorecardAttempt{timedOut("remote", 1)}, scorecardNothingToCount, ""},
		{"remote ended at its limit after announcing three waits", nil, []scorecardAttempt{timedOut("remote", 3)}, scorecardNothingToCount, ""},
		{"remote waited and ended at its limit, local ended at its limit with no word", nil, []scorecardAttempt{timedOut("remote", 1), timedOut("local", 0)}, scorecardTimedOut, "local"},
		{"remote waited and ended at its limit, local failed quickly", nil, []scorecardAttempt{timedOut("remote", 2), failed("local", 0)}, scorecardNothingToCount, ""},
		{"a quick failure that had announced a wait", nil, []scorecardAttempt{failed("remote", 1)}, scorecardNothingToCount, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, modes := scorecardVerdictOf(tc.result, tc.attempts)
			if got != tc.want || strings.Join(modes, ",") != tc.wantModes {
				t.Errorf("verdict %d with modes %v, want %d with %q", got, modes, tc.want, tc.wantModes)
			}
		})
	}
}

// The wait is the square of the count times one collection cycle, and never
// more than the tool update interval: a new version of the tool is looked
// for that often, and it is the likeliest thing to end a hang inside it.
func TestScorecardBackoffWaitGrowsToItsCap(t *testing.T) {
	if scorecardBackoffCap != ToolUpdateInterval {
		t.Fatalf("the longest wait is %v, want the tool update interval (%v)", scorecardBackoffCap, ToolUpdateInterval)
	}
	if scorecardBackoffCap != 30*day {
		t.Fatalf("the longest wait is %v; the documentation says 30 days", scorecardBackoffCap)
	}
	failedAt := time.Date(2026, 12, 1, 6, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		failures int
		cycle    time.Duration
		want     time.Duration // 0: no wait
	}{
		{"none", 0, day, 0},
		{"a daily cycle, 1", 1, day, day},
		{"a daily cycle, 2", 2, day, 4 * day},
		{"a daily cycle, 3", 3, day, 9 * day},
		{"a daily cycle, 4", 4, day, 16 * day},
		{"a daily cycle, 5", 5, day, 25 * day},
		{"a daily cycle, 6: 36 days is past the cap", 6, day, 30 * day},
		{"a daily cycle, 7", 7, day, 30 * day},
		{"a daily cycle, a thousand", 1000, day, 30 * day},
		{"a weekly cycle, 1", 1, 7 * day, 7 * day},
		{"a weekly cycle, 2", 2, 7 * day, 28 * day},
		{"a weekly cycle, 3: 63 days is past the cap", 3, 7 * day, 30 * day},
		{"a cycle longer than the cap", 1, 45 * day, 30 * day},
		{"no cycle given", 3, 0, 0},
		{"a negative cycle", 3, -day, 0},
		{"a negative count", -1, day, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := scorecardNextAttempt(db.ScorecardFailureState{Failures: tc.failures, LastFailedAt: failedAt}, tc.cycle)
			if tc.want == 0 {
				if !got.IsZero() {
					t.Errorf("next attempt at %v, want none", got)
				}
				return
			}
			if want := failedAt.Add(tc.want); !got.Equal(want) {
				t.Errorf("next attempt at %v (%v after the failure), want %v after it", got, got.Sub(failedAt), tc.want)
			}
		})
	}
	// A count with no failure time (a hand edit) has nothing to wait from.
	if got := scorecardNextAttempt(db.ScorecardFailureState{Failures: 4}, day); !got.IsZero() {
		t.Errorf("a count with no failure time: next attempt at %v, want none", got)
	}
	// However large the count, the wait stays inside (0, cap] and never
	// shrinks: the repository is always tried again.
	for _, cycle := range []time.Duration{time.Hour, day, 3 * day, 7 * day, 14 * day} {
		prev := time.Duration(0)
		for n := 1; n <= 20_000; n++ {
			wait := scorecardNextAttempt(db.ScorecardFailureState{Failures: n, LastFailedAt: failedAt}, cycle).Sub(failedAt)
			if wait <= 0 || wait > scorecardBackoffCap || wait < prev {
				t.Fatalf("cycle %v, %d failures: a wait of %v after %v", cycle, n, wait, prev)
			}
			prev = wait
		}
	}
}

func TestCheckScorecardBackoff(t *testing.T) {
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name     string
		failures int
		age      time.Duration // how long ago the last counted run ended; negative: no time stored
		cycle    time.Duration
		wantWait time.Duration // 0: the phase runs
	}{
		{"no failures", 0, -1, day, 0},
		{"no failures, an old time left behind", 0, time.Hour, day, 0},
		{"one failure, a second before one cycle has passed", 1, day - time.Second, day, day},
		{"one failure, exactly one cycle later: it runs", 1, day, day, 0},
		{"one failure, a second after", 1, day + time.Second, day, 0},
		{"one failure, just recorded", 1, 0, day, day},
		{"two failures, a second before four cycles", 2, 4*day - time.Second, day, 4 * day},
		{"two failures, four cycles later", 2, 4 * day, day, 0},
		{"two failures on a weekly cycle, three weeks later", 2, 21 * day, 7 * day, 28 * day},
		{"seven failures, a second before the cap", 7, 30*day - time.Second, day, 30 * day},
		{"seven failures, at the cap", 7, 30 * day, day, 0},
		{"a hundred failures, at the cap", 100, 30 * day, day, 0},
		{"a count with no time", 3, -1, day, 0},
		{"no cycle", 3, time.Minute, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeScorecardStore{failures: tc.failures, clock: func() time.Time { return now }}
			if tc.age >= 0 {
				store.failedAt = now.Add(-tc.age)
			}
			logger, logs := infoLogger()
			err := CheckScorecardBackoff(context.Background(), store, 7, tc.cycle, logger)
			if logs.Len() != 0 {
				t.Errorf("the check logged; a wait is the steady state and says nothing here:\n%s", logs)
			}
			if reads, records, clears := store.failureCalls(); reads != 1 || records != 0 || clears != 0 {
				t.Errorf("the check made %d reads, %d records, %d clears; want one read and no write", reads, records, clears)
			}
			if tc.wantWait == 0 {
				if err != nil {
					t.Fatalf("the phase must run, got %v", err)
				}
				return
			}
			var wait *ScorecardBackoffError
			if !errors.As(err, &wait) || !errors.Is(err, ErrScorecardBackoff) {
				t.Fatalf("got %v, want a *ScorecardBackoffError that is ErrScorecardBackoff", err)
			}
			if wantAt := store.failedAt.Add(tc.wantWait); wait.FailedAttempts != tc.failures || !wait.NextAttemptAt.Equal(wantAt) {
				t.Errorf("the skip says %d failed attempts and a next attempt at %v, want %d and %v", wait.FailedAttempts, wait.NextAttemptAt, tc.failures, wantAt)
			}
		})
	}
}

// A count that cannot be read is not "no failures" and not "wait": the read
// error is logged and the phase runs (one more attempt is the safe side).
func TestCheckScorecardBackoffRunsAndLogsWhenTheCountCannotBeRead(t *testing.T) {
	store := &fakeScorecardStore{failures: 5, failedAt: time.Now(), stateErr: errors.New("connection reset by peer")}
	logger, logs := infoLogger()
	if err := CheckScorecardBackoff(context.Background(), store, 7, day, logger); err != nil {
		t.Fatalf("a failed read must let the phase run, got %v", err)
	}
	line := logLine(logs.String(), scorecardCountUnreadLine)
	if !strings.Contains(line, "level=WARN") || !strings.Contains(line, "repo_id=7") || !strings.Contains(line, "connection reset by peer") {
		t.Errorf("the failed read must be one WARN naming the repository and the error:\n%s", logs)
	}

	// A read error that says "canceled" while the job is alive is a failed
	// read like any other.
	store = &fakeScorecardStore{failures: 5, failedAt: time.Now(), stateErr: context.Canceled}
	logger, logs = infoLogger()
	if err := CheckScorecardBackoff(context.Background(), store, 7, day, logger); err != nil {
		t.Fatalf("a failed read on a live job must let the phase run, got %v", err)
	}
	if logLine(logs.String(), scorecardCountUnreadLine) == "" {
		t.Errorf("the failed read was not logged:\n%s", logs)
	}
}

// A stop while the count is read is a stop: the job's own error comes back
// and nothing is logged.
func TestCheckScorecardBackoffStopDuringTheReadIsSilent(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	for _, stateErr := range []error{context.Canceled, nil} {
		store := &fakeScorecardStore{failures: 2, failedAt: time.Now(), stateErr: stateErr, stateHook: cancel}
		logger, logs := infoLogger()
		err := CheckScorecardBackoff(ctx, store, 7, day, logger)
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrScorecardBackoff) {
			t.Errorf("read error %v during a stop: got %v, want the job's context.Canceled", stateErr, err)
		}
		if logs.Len() != 0 {
			t.Errorf("a stop was logged:\n%s", logs)
		}
	}
}

// githubRun runs RunScorecard for a GitHub repository with a lent token.
func githubRun(t *testing.T, ctx context.Context, store *fakeScorecardStore, clone string, logger *slog.Logger) (*ScorecardResult, error) {
	t.Helper()
	return RunScorecard(ctx, store, 42, ScorecardOptions{
		RepoURL:         "https://github.com/o/r",
		LocalPath:       clone,
		RemotePrimary:   true,
		Timeout:         scorecardBackoffTestLimit,
		GithubToken:     "tok1",
		CollectionCycle: day,
	}, logger)
}

// localOnlyRun runs it for a repository of a platform that only runs local
// mode (GitLab, generic git).
func localOnlyRun(t *testing.T, ctx context.Context, store *fakeScorecardStore, clone string, logger *slog.Logger) (*ScorecardResult, error) {
	t.Helper()
	return RunScorecard(ctx, store, 42, ScorecardOptions{
		RepoURL:         "https://gitlab.com/o/r",
		LocalPath:       clone,
		Timeout:         scorecardBackoffTestLimit,
		CollectionCycle: day,
	}, logger)
}

// A run in which an attempt ended at its time limit, with no wait announced
// and nothing stored, is counted once, whatever led there, and one WARN
// names the repository, the count, the modes and the next attempt.
func TestScorecardTimeoutWithNothingStoredIsCounted(t *testing.T) {
	t0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name      string
		script    string
		localOnly bool
		noClone   bool
		stored    string // a stored set's mode, "" for none
		wantModes string
		wantErr   error
	}{
		{name: "a local-only platform", script: scriptSleeps, localOnly: true, wantModes: "local"},
		{name: "GitHub, both modes", script: scriptSleeps, wantModes: "remote,local"},
		{name: "GitHub, no clone to fall back to", script: scriptSleeps, noClone: true, wantModes: "remote"},
		{name: "GitHub, remote at its limit and the local run skipped over a stored remote set", script: scriptSleeps, stored: "remote", wantModes: "remote", wantErr: ErrScorecardRemoteSetKept},
		{name: "GitHub, remote at its limit and a quick local failure", script: scriptByMode(scriptSleeps, scriptFailsQuickly), wantModes: "remote"},
		{name: "GitHub, a quick remote failure and local at its limit", script: scriptByMode(scriptFailsQuickly, scriptSleeps), wantModes: "local"},
		{name: "GitHub, remote waited on a rate limit and local hung with no word", script: scriptByMode(scriptAnnouncesAWaitThenSleeps, scriptSleeps), wantModes: "local"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installFakeScorecard(t, tc.script)
			store := &fakeScorecardStore{clock: func() time.Time { return t0 }}
			if tc.stored != "" {
				store.storedMode, store.storedFound = tc.stored, true
			}
			clone := ""
			if !tc.noClone {
				clone = retainedClone(t)
			}
			logger, logs := infoLogger()
			run := githubRun
			if tc.localOnly {
				run = localOnlyRun
			}
			res, err := run(t, context.Background(), store, clone, logger)
			if res != nil || err == nil {
				t.Fatalf("result %v, error %v; want no result and an error", res, err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("error %v, want it to be %v", err, tc.wantErr)
			}
			reads, records, clears := store.failureCalls()
			if records != 1 || clears != 0 || reads != 0 {
				t.Fatalf("the count: %d records, %d clears, %d reads; want exactly one record (RunScorecard never reads the count)", records, clears, reads)
			}
			if n := strings.Count(logs.String(), scorecardCountedLine); n != 1 {
				t.Fatalf("%d lines say the run was counted, want one:\n%s", n, logs)
			}
			line := logLine(logs.String(), scorecardCountedLine)
			for _, want := range []string{
				"level=WARN", "repo_id=42", "failed_attempts=1",
				"timed_out_modes=" + tc.wantModes + " ",
				// One collection cycle (a day) after the store's clock.
				"next_attempt_at=2026-12-23T12:00:00.000Z",
			} {
				if !strings.Contains(line+" ", want) {
					t.Errorf("the WARN lacks %q:\n%s", want, line)
				}
			}
		})
	}
}

// The count grows, and the WARN's next attempt grows with its square.
func TestScorecardCountGrowsAndTheWarnNamesTheLaterAttempt(t *testing.T) {
	installFakeScorecard(t, scriptSleeps)
	t0 := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	store := &fakeScorecardStore{failures: 2, failedAt: t0.Add(-9 * day), clock: func() time.Time { return t0 }}
	logger, logs := infoLogger()
	if _, err := localOnlyRun(t, context.Background(), store, retainedClone(t), logger); err == nil {
		t.Fatal("the sleeping run must end at its limit")
	}
	line := logLine(logs.String(), scorecardCountedLine)
	// The third in a row: nine cycles of a day after the store's clock.
	if !strings.Contains(line, "failed_attempts=3") || !strings.Contains(line, "next_attempt_at=2026-12-31T12:00:00.000Z") {
		t.Errorf("the third failure in a row must say failed_attempts=3 and a next attempt nine days on:\n%s", logs)
	}
	if store.failures != 3 || !store.failedAt.Equal(t0) {
		t.Errorf("stored: %d failures at %v, want 3 at %v", store.failures, store.failedAt, t0)
	}
}

// A caller with no collection cycle
// is counted like any other; its WARN cannot say when the collection job
// will try next, and leaves that out.
func TestScorecardTimeoutWithoutACycleIsCountedAndNamesNoTime(t *testing.T) {
	installFakeScorecard(t, scriptSleeps)
	store := &fakeScorecardStore{}
	logger, logs := infoLogger()
	_, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/o/r",
		RemotePrimary: true,
		Timeout:       scorecardBackoffTestLimit,
		GithubToken:   "tok1",
	}, logger)
	if err == nil {
		t.Fatal("the sleeping run must end at its limit")
	}
	if _, records, _ := store.failureCalls(); records != 1 {
		t.Fatalf("%d records, want 1: a run with no cycle is counted too", records)
	}
	line := logLine(logs.String(), scorecardCountedLine)
	if !strings.Contains(line, "failed_attempts=1") || !strings.Contains(line, "timed_out_modes=remote") {
		t.Errorf("the WARN must carry the count and the mode:\n%s", logs)
	}
	if strings.Contains(line, "next_attempt_at") {
		t.Errorf("with no cycle the WARN must not name a next attempt:\n%s", line)
	}
}

// A stored result clears the count, in whichever mode it was produced, and
// also when the remote attempt before it had ended at its limit: a result
// is produced for the repository at every cycle, and a wait would withhold
// it.
func TestScorecardStoredResultClearsTheCount(t *testing.T) {
	for _, tc := range []struct {
		name      string
		script    string
		localOnly bool
		wantMode  string
	}{
		{"a remote result", scriptSucceeds, false, "remote"},
		{"a local result on a local-only platform", scriptSucceeds, true, "local"},
		{"a local result after a quick remote failure", scriptByMode(scriptFailsQuickly, scriptSucceeds), false, "local"},
		{"a local result after remote ended at its limit", scriptByMode(scriptSleeps, scriptSucceeds), false, "local"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installFakeScorecard(t, tc.script)
			store := &fakeScorecardStore{failures: 4, failedAt: time.Now().Add(-40 * day)}
			logger, logs := infoLogger()
			run := githubRun
			if tc.localOnly {
				run = localOnlyRun
			}
			res, err := run(t, context.Background(), store, retainedClone(t), logger)
			if err != nil || res == nil || res.Mode != tc.wantMode || res.Discarded {
				t.Fatalf("result %+v, error %v; want a stored %s result", res, err, tc.wantMode)
			}
			reads, records, clears := store.failureCalls()
			if clears != 1 || records != 0 || reads != 0 {
				t.Errorf("the count: %d clears, %d records, %d reads; want exactly one clear", clears, records, reads)
			}
			if store.failures != 0 || !store.failedAt.IsZero() {
				t.Errorf("stored after the result: %d failures at %v, want none", store.failures, store.failedAt)
			}
			if strings.Contains(logs.String(), scorecardCountedLine) {
				t.Errorf("a run with a stored result was counted as timed out:\n%s", logs)
			}
		})
	}
}

// An attempt that ended at its limit after scorecard announced a rate-limit
// wait says nothing about the repository: it is not counted. Nothing was
// stored either, so the count is not cleared.
func TestScorecardRateLimitWaitTimeoutIsNotCounted(t *testing.T) {
	for _, tc := range []struct {
		name    string
		script  string
		noClone bool
		stored  string
	}{
		{name: "no clone to fall back to", script: scriptAnnouncesAWaitThenSleeps, noClone: true},
		{name: "the local run skipped over a stored remote set", script: scriptAnnouncesAWaitThenSleeps, stored: "remote"},
		{name: "a quick local failure after it", script: scriptByMode(scriptAnnouncesAWaitThenSleeps, scriptFailsQuickly)},
		{name: "a Retry-After wait", script: "echo '" + scorecardRetryAfterLine + "' >&2; sleep 30", noClone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installFakeScorecard(t, tc.script)
			store := &fakeScorecardStore{failures: 1, failedAt: time.Now().Add(-2 * day)}
			if tc.stored != "" {
				store.storedMode, store.storedFound = tc.stored, true
			}
			clone := ""
			if !tc.noClone {
				clone = retainedClone(t)
			}
			logger, logs := infoLogger()
			res, err := githubRun(t, context.Background(), store, clone, logger)
			if res != nil || err == nil {
				t.Fatalf("result %v, error %v; want no result and an error", res, err)
			}
			if !strings.Contains(logs.String(), "timed_out=true") || !strings.Contains(logs.String(), "rate_limit_waits=1") {
				t.Fatalf("the premise: an attempt at its limit with one announced wait:\n%s", logs)
			}
			if reads, records, clears := store.failureCalls(); records != 0 || clears != 0 || reads != 0 {
				t.Errorf("the count: %d records, %d clears, %d reads; want it left alone", records, clears, reads)
			}
			if store.failures != 1 {
				t.Errorf("stored count %d, want it unchanged at 1", store.failures)
			}
			if strings.Contains(logs.String(), scorecardCountedLine) {
				t.Errorf("a rate-limit sleep was counted against the repository:\n%s", logs)
			}
		})
	}
}

// A failure that did not reach the time limit costs seconds: it is not
// counted, and it is not a result, so it clears nothing.
func TestScorecardQuickFailureIsNeitherCountedNorCleared(t *testing.T) {
	for _, tc := range []struct {
		name      string
		script    string
		localOnly bool
	}{
		{"both modes exit 1", scriptFailsQuickly, false},
		{"a local-only platform exits 1", scriptFailsQuickly, true},
		{"output that is not a report", `echo "not json"`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installFakeScorecard(t, tc.script)
			store := &fakeScorecardStore{failures: 2, failedAt: time.Now().Add(-10 * day)}
			logger, logs := infoLogger()
			run := githubRun
			if tc.localOnly {
				run = localOnlyRun
			}
			if res, err := run(t, context.Background(), store, retainedClone(t), logger); res != nil || err == nil {
				t.Fatalf("result %v, error %v; want a failure", res, err)
			}
			if reads, records, clears := store.failureCalls(); records != 0 || clears != 0 || reads != 0 {
				t.Errorf("the count: %d records, %d clears, %d reads; want it left alone", records, clears, reads)
			}
			if strings.Contains(logs.String(), scorecardCountedLine) {
				t.Errorf("a quick failure was counted:\n%s", logs)
			}
		})
	}
}

// A skip and a run that never starts the subprocess leave the count alone.
func TestScorecardSkipsLeaveTheCountAlone(t *testing.T) {
	for _, tc := range []struct {
		name    string
		opts    ScorecardOptions
		stored  string
		wantErr error
	}{
		{name: "no token lent and no clone", opts: ScorecardOptions{RepoURL: "https://github.com/o/r", RemotePrimary: true}, wantErr: ErrScorecardNoToken},
		{name: "a local-only platform with no clone", opts: ScorecardOptions{RepoURL: "https://gitlab.com/o/r"}},
		{name: "a base URL that is not public GitHub and no clone", opts: ScorecardOptions{RepoURL: "https://github.com/o/r", RemotePrimary: true, GithubToken: "tok1", APIBaseURL: "https://ghe.example.invalid/api/v3"}},
		{name: "a local-only platform over a stored remote set", opts: ScorecardOptions{RepoURL: "https://gitlab.com/o/r", LocalPath: "clone"}, stored: "remote", wantErr: ErrScorecardRemoteSetKept},
		{name: "a URL that carries credentials", opts: ScorecardOptions{RepoURL: "https://user:secret@github.com/o/r", RemotePrimary: true, GithubToken: "tok1"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			argsLog, _ := installFakeScorecard(t, scriptSucceeds)
			store := &fakeScorecardStore{failures: 3, failedAt: time.Now()}
			if tc.stored != "" {
				store.storedMode, store.storedFound = tc.stored, true
			}
			opts := tc.opts
			if opts.LocalPath == "clone" {
				opts.LocalPath = retainedClone(t)
			}
			opts.Timeout, opts.CollectionCycle = 10*time.Second, day
			logger, _ := infoLogger()
			res, err := RunScorecard(context.Background(), store, 42, opts, logger)
			if res != nil {
				t.Fatalf("a skip returned a result: %+v", res)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("error %v, want %v", err, tc.wantErr)
			}
			if lines := readLines(t, argsLog); len(lines) != 0 {
				t.Fatalf("the premise: the subprocess must not start, got %v", lines)
			}
			if reads, records, clears := store.failureCalls(); reads != 0 || records != 0 || clears != 0 {
				t.Errorf("the count: %d reads, %d records, %d clears; want none", reads, records, clears)
			}
		})
	}

	t.Run("scorecard is not installed", func(t *testing.T) {
		t.Setenv("PATH", t.TempDir())
		store := &fakeScorecardStore{failures: 3, failedAt: time.Now()}
		logger, _ := infoLogger()
		res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{RepoURL: "https://github.com/o/r", RemotePrimary: true, GithubToken: "tok1"}, logger)
		if res != nil || err != nil {
			t.Fatalf("result %v, error %v; want nothing run", res, err)
		}
		if reads, records, clears := store.failureCalls(); reads != 0 || records != 0 || clears != 0 {
			t.Errorf("the count: %d reads, %d records, %d clears; want none", reads, records, clears)
		}
	})
}

// A result that was produced and not stored (the persist refused it, or
// failed) is not a stored result: it clears nothing. When an attempt before
// it had ended at its limit, the run is counted.
func TestScorecardResultThatWasNotStoredIsNotAStoredResult(t *testing.T) {
	// The stored mode cannot be read in front of the local run, so the run
	// is made; the persist then finds the remote set and refuses the result.
	refusing := func() *fakeScorecardStore {
		return &fakeScorecardStore{storedMode: "remote", storedFound: true, probeErr: errors.New("probe failed"), failures: 2, failedAt: time.Now()}
	}

	t.Run("refused after a quick remote failure", func(t *testing.T) {
		installFakeScorecard(t, scriptByMode(scriptFailsQuickly, scriptSucceeds))
		store := refusing()
		logger, _ := infoLogger()
		res, err := githubRun(t, context.Background(), store, retainedClone(t), logger)
		if err != nil || res == nil || !res.Discarded {
			t.Fatalf("result %+v, error %v; want a discarded result", res, err)
		}
		if _, records, clears := store.failureCalls(); records != 0 || clears != 0 {
			t.Errorf("the count: %d records, %d clears; want it left alone", records, clears)
		}
	})

	t.Run("refused after remote ended at its limit", func(t *testing.T) {
		installFakeScorecard(t, scriptByMode(scriptSleeps, scriptSucceeds))
		store := refusing()
		logger, logs := infoLogger()
		res, err := githubRun(t, context.Background(), store, retainedClone(t), logger)
		if err != nil || res == nil || !res.Discarded {
			t.Fatalf("result %+v, error %v; want a discarded result", res, err)
		}
		if _, records, clears := store.failureCalls(); records != 1 || clears != 0 {
			t.Errorf("the count: %d records, %d clears; want one record", records, clears)
		}
		if line := logLine(logs.String(), scorecardCountedLine); !strings.Contains(line, "timed_out_modes=remote ") || !strings.Contains(line, "failed_attempts=3") {
			t.Errorf("the WARN must name the remote attempt and the third failure:\n%s", logs)
		}
	})

	t.Run("the persist failed after a successful remote run", func(t *testing.T) {
		installFakeScorecard(t, scriptSucceeds)
		store := &fakeScorecardStore{modeErr: errors.New("persist failed"), failures: 2, failedAt: time.Now()}
		logger, _ := infoLogger()
		res, err := githubRun(t, context.Background(), store, "", logger)
		if res != nil || err == nil {
			t.Fatalf("result %v, error %v; want the persist's error", res, err)
		}
		if _, records, clears := store.failureCalls(); records != 0 || clears != 0 {
			t.Errorf("the count: %d records, %d clears; want it left alone", records, clears)
		}
	})
}

// A stop is never counted: not when it ends the attempt, and not when it
// arrives after an attempt had already ended at its own limit.
func TestScorecardStopIsNeverCounted(t *testing.T) {
	t.Run("the stop ends the attempt", func(t *testing.T) {
		installFakeScorecard(t, scriptSleeps)
		store := &fakeScorecardStore{failures: 1, failedAt: time.Now()}
		ctx, cancel := context.WithCancel(context.Background())
		time.AfterFunc(200*time.Millisecond, cancel)
		logger, logs := infoLogger()
		_, err := RunScorecard(ctx, store, 42, ScorecardOptions{
			RepoURL: "https://gitlab.com/o/r", LocalPath: retainedClone(t), Timeout: 20 * time.Second, CollectionCycle: day,
		}, logger)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error %v, want the stop", err)
		}
		if reads, records, clears := store.failureCalls(); reads != 0 || records != 0 || clears != 0 {
			t.Errorf("the count: %d reads, %d records, %d clears; want none on a stop", reads, records, clears)
		}
		if strings.Contains(logs.String(), scorecardCountedLine) || strings.Contains(logs.String(), scorecardNotCountedLine) {
			t.Errorf("a stop was counted or its count logged:\n%s", logs)
		}
	})

	t.Run("the stop arrives after the remote attempt ended at its limit", func(t *testing.T) {
		installFakeScorecard(t, scriptSleeps)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store := &fakeScorecardStore{failures: 1, failedAt: time.Now()}
		// The store is asked about the stored mode in front of the local
		// run; the stop arrives during that question.
		store.probeHook = func(context.Context) error { cancel(); return context.Canceled }
		logger, logs := infoLogger()
		_, err := githubRun(t, ctx, store, retainedClone(t), logger)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("error %v, want the stop", err)
		}
		if !strings.Contains(logs.String(), "timed_out=true") {
			t.Fatalf("the premise: the remote attempt ended at its limit before the stop:\n%s", logs)
		}
		if _, records, clears := store.failureCalls(); records != 0 || clears != 0 {
			t.Errorf("the count: %d records, %d clears; want none on a stop", records, clears)
		}
		if strings.Contains(logs.String(), scorecardCountedLine) {
			t.Errorf("a stopped run was counted:\n%s", logs)
		}
	})
}

// The count's own writes are bookkeeping: when one fails it is logged, and
// the run's result and error are what they would have been.
func TestScorecardCountWriteFailuresAreLoggedAndChangeNothingElse(t *testing.T) {
	t.Run("the record fails", func(t *testing.T) {
		installFakeScorecard(t, scriptSleeps)
		store := &fakeScorecardStore{recordErr: errors.New("deadlock detected")}
		logger, logs := infoLogger()
		res, err := localOnlyRun(t, context.Background(), store, retainedClone(t), logger)
		if res != nil || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("result %v, error %v; want the attempt's own time-limit error", res, err)
		}
		line := logLine(logs.String(), scorecardNotCountedLine)
		if !strings.Contains(line, "level=WARN") || !strings.Contains(line, "repo_id=42") || !strings.Contains(line, "deadlock detected") {
			t.Errorf("the failed record must be one WARN naming the repository and the error:\n%s", logs)
		}
		if strings.Contains(logs.String(), scorecardCountedLine) {
			t.Errorf("a run whose count was not written was reported as counted:\n%s", logs)
		}
	})

	t.Run("the clear fails", func(t *testing.T) {
		installFakeScorecard(t, scriptSucceeds)
		store := &fakeScorecardStore{clearErr: errors.New("deadlock detected"), failures: 2, failedAt: time.Now()}
		logger, logs := infoLogger()
		res, err := localOnlyRun(t, context.Background(), store, retainedClone(t), logger)
		if err != nil || res == nil || res.Mode != "local" {
			t.Fatalf("result %+v, error %v; want the stored local result", res, err)
		}
		line := logLine(logs.String(), scorecardNotClearedLine)
		if !strings.Contains(line, "level=WARN") || !strings.Contains(line, "repo_id=42") || !strings.Contains(line, "deadlock detected") {
			t.Errorf("the failed clear must be one WARN naming the repository and the error:\n%s", logs)
		}
	})

	t.Run("a stop during the record is silent", func(t *testing.T) {
		installFakeScorecard(t, scriptSleeps)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store := &fakeScorecardStore{recordErr: context.Canceled, failureHook: func(op string) {
			if op == "record" {
				cancel()
			}
		}}
		logger, logs := infoLogger()
		_, _ = localOnlyRun(t, ctx, store, retainedClone(t), logger)
		if _, records, _ := store.failureCalls(); records != 1 {
			t.Fatalf("the premise: the record was reached, got %d", records)
		}
		if strings.Contains(logs.String(), scorecardNotCountedLine) || strings.Contains(logs.String(), scorecardCountedLine) {
			t.Errorf("a stop during the record was logged:\n%s", logs)
		}
	})

	t.Run("a stop during the clear is silent", func(t *testing.T) {
		installFakeScorecard(t, scriptSucceeds)
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		store := &fakeScorecardStore{clearErr: context.Canceled, failureHook: func(op string) {
			if op == "clear" {
				cancel()
			}
		}}
		logger, logs := infoLogger()
		_, _ = localOnlyRun(t, ctx, store, retainedClone(t), logger)
		if _, _, clears := store.failureCalls(); clears != 1 {
			t.Fatalf("the premise: the clear was reached, got %d", clears)
		}
		if strings.Contains(logs.String(), scorecardNotClearedLine) {
			t.Errorf("a stop during the clear was logged:\n%s", logs)
		}
	})
}

// scorecardAttemptsOver counts the scorecard attempts a repository gets in
// horizon when its every attempt ends at the limit. Its collection job
// reaches the scorecard phase every cycle, from time 0; the phase runs when
// the wait since the last counted run has passed (scorecardNextAttempt, the
// rule under test); a counted run is stamped stampDelay after its cycle's
// phase began (the time the attempts themselves took).
func scorecardAttemptsOver(cycle, stampDelay, horizon time.Duration) (attempts int) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var state db.ScorecardFailureState
	for at := time.Duration(0); at < horizon; at += cycle {
		now := start.Add(at)
		if next := scorecardNextAttempt(state, cycle); !next.IsZero() && now.Before(next) {
			continue // inside the wait: the phase is skipped this cycle
		}
		attempts++
		state.Failures++
		state.LastFailedAt = now.Add(stampDelay)
	}
	return attempts
}

// The steady state of a repository whose scorecard run always ends at the
// limit, over its first 30, 90 and 365 days. Without the count it is tried
// at every cycle. The expected numbers are worked out by hand from the
// rule; the days of each attempt are in the comments.
func TestScorecardBackoffSteadyState(t *testing.T) {
	const bothModes = 30 * time.Minute // two attempts of the default 15 minutes
	for _, tc := range []struct {
		name       string
		cycle      time.Duration
		stampDelay time.Duration
		want       [3]int // attempts in the first 30, 90 and 365 days
		before     [3]int // the same with no count: one per cycle
	}{
		// Days 0, 1, 5, 14 | 30, 55, 85 | 115, 145, ... 355 (every 30).
		{"a daily cycle, jobs running late", day, 0, [3]int{4, 7, 16}, [3]int{30, 90, 365}},
		// The stamp is half an hour after the phase began, so the cycle that
		// falls exactly on the end of the wait is still inside it:
		// days 0, 2, 7, 17 | 34, 60 | 91, 122, ... 339 (every 31).
		{"a daily cycle, jobs exactly on time", day, bothModes, [3]int{4, 6, 15}, [3]int{30, 90, 365}},
		// Days 0, 7 | 35, 70 | 105, 140, ... 350 (every 35: the first cycle
		// after the 30-day cap).
		{"a weekly cycle, jobs running late", 7 * day, 0, [3]int{2, 4, 12}, [3]int{5, 13, 53}},
		// Days 0, 14 | 49, 84 | 119, 154, ... 364.
		{"a weekly cycle, jobs exactly on time", 7 * day, bothModes, [3]int{2, 4, 12}, [3]int{5, 13, 53}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i, horizon := range []time.Duration{30 * day, 90 * day, 365 * day} {
				if got := scorecardAttemptsOver(tc.cycle, tc.stampDelay, horizon); got != tc.want[i] {
					t.Errorf("first %d days: %d attempts, want %d", int(horizon/day), got, tc.want[i])
				}
				cycles := int((horizon + tc.cycle - 1) / tc.cycle)
				if cycles != tc.before[i] {
					t.Errorf("first %d days: %d cycles, the table says %d", int(horizon/day), cycles, tc.before[i])
				}
			}
		})
	}
}

// RunScorecard notes its outcome on every way out, and records each
// subprocess run it makes.
func TestRunScorecardNotesEveryOutcomeAndRecordsEveryAttempt(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/collector", "func RunScorecard("))
	note := strings.Index(body, "defer func() { noteScorecardOutcome(ctx, store, repoID, opts, result, attempts, logger) }()")
	firstReturn := strings.Index(body, "return ")
	if note < 0 || firstReturn < 0 || note > firstReturn {
		t.Fatal("RunScorecard must defer noteScorecardOutcome before its first return, so that no way out skips the count")
	}
	invocations := strings.Count(body, "invokeScorecard(")
	if recorded := strings.Count(body, "attempts = append(attempts, "); invocations == 0 || recorded != invocations {
		t.Errorf("RunScorecard runs the subprocess at %d sites and records %d of them in attempts", invocations, recorded)
	}
	for _, read := range []string{"CheckScorecardBackoff(", ".ScorecardFailureState("} {
		if strings.Contains(body, read) {
			t.Errorf("RunScorecard must not look at the count (%s): the collection job's phase asks before it calls, and a pass by hand runs regardless", read)
		}
	}
	// The count has one reader and one pair of writers in the package.
	pkg := srctest.StripGoComments(srctest.PackageSource(t, "internal/collector", 50))
	for call, want := range map[string]int{".ScorecardFailureState(": 1, ".RecordScorecardFailure(": 1, ".ClearScorecardFailures(": 1} {
		if n := strings.Count(pkg, call); n != want {
			t.Errorf("%s has %d callers in the collector, want %d", call, n, want)
		}
	}
}

// An attempt whose report was complete before the time limit stopped the
// process is a successful attempt, not a timed-out one: the limit passed,
// and the attempt did not fail.
func TestScorecardAttemptThatReportedBeforeItsLimitIsNotTimedOut(t *testing.T) {
	installFakeScorecard(t, scriptSucceeds+"; sleep 30")
	scorecardPath, err := exec.LookPath("scorecard")
	if err != nil {
		t.Fatal(err)
	}
	logger, logs := infoLogger()
	attempt, err := invokeScorecard(context.Background(), scorecardPath, 42, "https://github.com/o/r", "", scorecardBackoffTestLimit, "tok1", logger)
	if err != nil || attempt.Report == nil {
		t.Fatalf("attempt %+v, error %v; want the report it wrote", attempt, err)
	}
	if !strings.Contains(logs.String(), "ok=true") || !strings.Contains(logs.String(), "timed_out=true") {
		t.Fatalf("the premise: a successful attempt whose time limit passed:\n%s", logs)
	}
	if attempt.TimedOut {
		t.Error("a successful attempt was marked as timed out: it would be counted against its repository when its result is not stored")
	}

	// And an attempt that failed at its limit is.
	installFakeScorecard(t, scriptSleeps)
	if scorecardPath, err = exec.LookPath("scorecard"); err != nil {
		t.Fatal(err)
	}
	attempt, err = invokeScorecard(context.Background(), scorecardPath, 42, "https://github.com/o/r", "", scorecardBackoffTestLimit, "tok1", logger)
	if !errors.Is(err, context.DeadlineExceeded) || !attempt.TimedOut || attempt.Report != nil || attempt.Mode != "remote" {
		t.Errorf("a remote attempt that slept past its limit: %+v, %v; want TimedOut, no report and the time-limit error", attempt, err)
	}
}
