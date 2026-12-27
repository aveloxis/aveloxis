// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// 2026-09-12 operator rule: each scorecard run either delivers the full
// check set or leaves the prior complete set in place. Before this,
// persistScorecard rotated the current rows to history UNCONDITIONALLY
// and inserted whatever the run produced — so a 15-minute remote
// timeout followed by a successful local fallback REPLACED an 18-check
// remote set with an 11-check local one, and 10,214 repos on a production fleet
// came to hold the 7-check deficit (Branch-Protection, CII-Best-
// Practices, CI-Tests, Code-Review, Contributors, Maintained,
// Signed-Releases: zero rows in local mode). A consumer reading the
// scorecard table cannot tell "this project has no code review" from
// "the run that could measure code review timed out".
//
// The discriminator is the stored scorecard_mode, not the check count:
// remote is the complete set; local is by construction a subset;
// GitLab/generic-git repos are local-only, so local-over-local is their
// normal replace path with no special case.

package collector

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
)

// runLocalFallback drives RunScorecard through a failed remote attempt
// into a successful local one against a store pre-seeded with the given
// current mode — the exact production shape that produced the deficit.
func runLocalFallback(t *testing.T, store *fakeScorecardStore) (*ScorecardResult, error) {
	t.Helper()
	installFakeScorecard(t,
		`case "$1" in --repo) exit 1;; --local) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	return RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/augurlabs/augur",
		LocalPath:     t.TempDir(),
		RemotePrimary: true,
		Timeout:       time.Minute,
		GithubToken:   "tok1",
	}, quietLogger())
}

// TestScorecardLocalRunNeverReplacesStoredRemoteSet is the red test for
// the deficit: a stored REMOTE set must survive a local-mode run
// untouched — no rotation, no insert — and the run must still report
// what happened (mode local, the attempt cost is real) so the phase log
// stays honest.
//
// Since 0.30.4 RunScorecard asks the store first and does not make a local
// run over a stored remote set at all (the next test for the fallback;
// scorecard_local_arms_test.go for every arm). A local run still reaches the
// persist when that probe FAILS (an error is not "no prior set", SR-5, so
// the run is made), which is how this test drives the persist's own refusal:
// the invariant is the store's, whatever the caller decided.
func TestScorecardLocalRunNeverReplacesStoredRemoteSet(t *testing.T) {
	store := &fakeScorecardStore{storedMode: "remote", storedFound: true, probeErr: errors.New("probe: connection reset")}
	res, err := runLocalFallback(t, store)
	if err != nil {
		t.Fatalf("RunScorecard: %v", err)
	}
	if res == nil || res.Mode != "local" {
		t.Fatalf("result = %+v, want a local-mode result (the attempt happened; only the write is refused)", res)
	}
	if !res.Discarded {
		t.Error("result.Discarded must be true so the phase log can say the run was not written")
	}
	for _, c := range store.snapshot() {
		if c == "rotate" || strings.HasPrefix(c, "insert:") {
			t.Fatalf("persist calls = %v — a local (partial) run must NEVER rotate or insert over a stored remote (complete) set", store.snapshot())
		}
	}
}

// TestScorecardSkipsTheLocalFallbackWhenARemoteSetIsStored (0.30.4): when
// the remote attempt fails and the store already holds a complete remote
// set, the local fallback could only be discarded (scorecardReplaceAllowed
// refuses local over remote), so it is not run. In 20 hours of a production
// log 24 of 25 finished local fallbacks were discarded this way and 19 more
// spent the whole 15-minute cap first.
// The remote failure is still reported, under its own sentinel, and nothing
// is persisted.
func TestScorecardSkipsTheLocalFallbackWhenARemoteSetIsStored(t *testing.T) {
	store := &fakeScorecardStore{storedMode: "remote", storedFound: true}
	argsLog, _ := installFakeScorecard(t,
		`case "$1" in --repo) exit 1;; --local) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/augurlabs/augur",
		LocalPath:     t.TempDir(), // a backstop is available, and must not be used
		RemotePrimary: true,
		Timeout:       time.Minute,
		GithubToken:   "tok1",
	}, quietLogger())
	if !errors.Is(err, ErrScorecardRemoteSetKept) {
		t.Fatalf("err = %v, want ErrScorecardRemoteSetKept", err)
	}
	if res != nil {
		t.Errorf("result = %+v, want nil: no run was persisted", res)
	}
	invocations := readLines(t, argsLog)
	if len(invocations) != 1 || !strings.HasPrefix(invocations[0], "--repo") {
		t.Fatalf("invocations = %q, want the remote attempt only (no --local run)", invocations)
	}
	if calls := store.snapshot(); len(calls) != 0 {
		t.Fatalf("persist calls = %v, want none", calls)
	}
	if store.probes != 1 {
		t.Fatalf("probes = %d, want 1", store.probes)
	}
}

// TestScorecardStopDuringTheProbeIsAStop: a shutdown that arrives while the
// store is asked returns the stop, logs nothing, and runs no local fallback,
// whatever the store holds.
func TestScorecardStopDuringTheProbeIsAStop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	store := &fakeScorecardStore{storedMode: "local", storedFound: true,
		probeHook: func(pctx context.Context) error { cancel(); return pctx.Err() }}
	argsLog, _ := installFakeScorecard(t,
		`case "$1" in --repo) exit 1;; --local) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	var logs strings.Builder
	res, err := RunScorecard(ctx, store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/augurlabs/augur",
		LocalPath:     t.TempDir(),
		RemotePrimary: true,
		Timeout:       time.Minute,
		GithubToken:   "tok1",
	}, slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
	if !errors.Is(err, context.Canceled) || res != nil {
		t.Fatalf("res = %+v, err = %v, want nil and context.Canceled", res, err)
	}
	if invocations := readLines(t, argsLog); len(invocations) != 1 {
		t.Fatalf("invocations = %q, want the remote attempt only", invocations)
	}
	if strings.Contains(logs.String(), "local fallback not run") || strings.Contains(logs.String(), "falling back to local") {
		t.Errorf("a stop must log no fallback line:\n%s", logs.String())
	}
}

// TestScorecardStillFallsBackWhenTheStoredSetIsNotRemote: the skip is only
// for a stored remote set. With a local set or none, the local fallback is
// the best obtainable result and runs as before (the matrix below checks its
// write; this checks the probe and the second invocation).
func TestScorecardStillFallsBackWhenTheStoredSetIsNotRemote(t *testing.T) {
	for _, tc := range []struct {
		name        string
		storedMode  string
		storedFound bool
	}{{"stored local", "local", true}, {"nothing stored", "", false}} {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeScorecardStore{storedMode: tc.storedMode, storedFound: tc.storedFound}
			argsLog, _ := installFakeScorecard(t,
				`case "$1" in --repo) exit 1;; --local) printf '%s' '`+fakeScorecardJSON+`';; esac`)
			res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
				RepoURL:       "https://github.com/augurlabs/augur",
				LocalPath:     t.TempDir(),
				RemotePrimary: true,
				Timeout:       time.Minute,
				GithubToken:   "tok1",
			}, quietLogger())
			if err != nil || res == nil || res.Mode != "local" || res.Discarded {
				t.Fatalf("res = %+v, err = %v, want a written local result", res, err)
			}
			if invocations := readLines(t, argsLog); len(invocations) != 2 {
				t.Fatalf("invocations = %q, want --repo then --local", invocations)
			}
			if store.probes != 1 {
				t.Fatalf("probes = %d, want 1", store.probes)
			}
		})
	}
}

// TestScorecardReplaceMatrix pins the other three cells: remote replaces
// anything (best obtainable), local replaces local (no better data
// exists — the GitLab/generic normal path), local stores over nothing.
func TestScorecardReplaceMatrix(t *testing.T) {
	cases := []struct {
		name        string
		remoteOK    bool
		storedMode  string
		storedFound bool
	}{
		{"remote over remote", true, "remote", true},
		{"remote over local", true, "local", true},
		{"local over local", false, "local", true},
		{"local over none", false, "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := &fakeScorecardStore{storedMode: tc.storedMode, storedFound: tc.storedFound}
			var body string
			if tc.remoteOK {
				body = `case "$1" in --repo) printf '%s' '` + fakeScorecardJSON + `';; *) exit 3;; esac`
			} else {
				body = `case "$1" in --repo) exit 1;; --local) printf '%s' '` + fakeScorecardJSON + `';; esac`
			}
			installFakeScorecard(t, body)
			res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
				RepoURL:       "https://github.com/augurlabs/augur",
				LocalPath:     t.TempDir(),
				RemotePrimary: true,
				Timeout:       time.Minute,
				GithubToken:   "tok1",
			}, quietLogger())
			if err != nil {
				t.Fatalf("RunScorecard: %v", err)
			}
			if res.Discarded {
				t.Fatalf("%s: the run was discarded; only local-over-remote may be", tc.name)
			}
			calls := store.snapshot()
			rotated, inserted := 0, 0
			for _, c := range calls {
				if c == "rotate" {
					rotated++
				}
				if strings.HasPrefix(c, "insert:") {
					inserted++
				}
			}
			if rotated != 1 || inserted != 3 {
				t.Fatalf("%s: persist calls = %v, want one rotate + __overall__ + 2 checks", tc.name, calls)
			}
		})
	}
}

// TestScorecardModeProbeErrorWritesNothing (SR-5): a CurrentScorecardMode
// ERROR is not "no prior set". Rotating on bad information is exactly
// the deficit under a different cause, so the write is skipped and the
// error surfaces.
func TestScorecardModeProbeErrorWritesNothing(t *testing.T) {
	store := &fakeScorecardStore{modeErr: errors.New("pool closed")}
	res, err := runLocalFallback(t, store)
	if err == nil {
		t.Fatal("a mode-probe error must surface, not be read as 'no prior set'")
	}
	if res != nil {
		t.Errorf("result = %+v, want nil on a probe error", res)
	}
	for _, c := range store.snapshot() {
		if c == "rotate" || strings.HasPrefix(c, "insert:") {
			t.Fatalf("persist calls = %v — nothing may be rotated or inserted when the current mode is unknown", store.snapshot())
		}
	}
}

// TestScorecardLocalOnlyPlatformStillReplaces: GitLab/generic repos are
// local-only by construction, so their local runs must keep replacing
// their stored local sets — the gate keys on MODE, never on platform.
func TestScorecardLocalOnlyPlatformStillReplaces(t *testing.T) {
	store := &fakeScorecardStore{storedMode: "local", storedFound: true}
	installFakeScorecard(t, `printf '%s' '`+fakeScorecardJSON+`'`)
	res, err := RunScorecard(context.Background(), store, 7, ScorecardOptions{
		RepoURL:       "https://gitlab.com/petsc/petsc",
		LocalPath:     t.TempDir(),
		RemotePrimary: false,
		Timeout:       time.Minute,
	}, quietLogger())
	if err != nil {
		t.Fatalf("RunScorecard: %v", err)
	}
	if res.Discarded {
		t.Fatal("a local-only platform's local run over its own local set must be written")
	}
	calls := store.snapshot()
	if len(calls) < 2 || calls[len(calls)-1] != "insert:Code-Review:8:local" {
		t.Fatalf("persist calls = %v, want the local set written", calls)
	}
	if calls[1] != "rotate" {
		t.Fatalf("persist calls = %v, want the mode probe then the rotation", calls)
	}
	_ = db.ScorecardOverallName
}

// TestScorecardPersistFailureAfterRemoteSuccessDoesNotFallBack (L10
// pass on the PR #203 fixes): the fused persist transaction can now
// fail for any store reason, not just the mode read. A store failure
// after a SUCCESSFUL remote run must surface as that error — never be
// mistaken for a remote failure that triggers the local backstop (a
// second 15-minute subprocess run, and possibly an 11-check local set
// written over the complete result that was just thrown away).
func TestScorecardPersistFailureAfterRemoteSuccessDoesNotFallBack(t *testing.T) {
	store := &fakeScorecardStore{modeErr: errors.New("pool closed")}
	argsLog, _ := installFakeScorecard(t,
		`case "$1" in --repo) printf '%s' '`+fakeScorecardJSON+`';; --local) printf '%s' '`+fakeScorecardJSON+`';; esac`)
	res, err := RunScorecard(context.Background(), store, 42, ScorecardOptions{
		RepoURL:       "https://github.com/augurlabs/augur",
		LocalPath:     t.TempDir(), // a backstop IS available — and must not be used
		RemotePrimary: true,
		Timeout:       time.Minute,
		GithubToken:   "tok1",
	}, quietLogger())
	if err == nil || !errors.Is(err, errScorecardModeProbe) {
		t.Fatalf("err = %v, want the persist sentinel surfaced unchanged", err)
	}
	if res != nil {
		t.Errorf("result = %+v, want nil", res)
	}
	invocations := readLines(t, argsLog)
	if len(invocations) != 1 || !strings.Contains(invocations[0], "--repo") {
		t.Fatalf("scorecard invocations = %v, want exactly the one --repo run — a persist failure must not fall back to a local run", invocations)
	}
	for _, c := range store.snapshot() {
		if c == "rotate" || strings.HasPrefix(c, "insert:") {
			t.Fatalf("persist calls = %v — nothing may be written", store.snapshot())
		}
	}
}
