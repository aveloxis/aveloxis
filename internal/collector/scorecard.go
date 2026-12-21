// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package collector — scorecard.go runs the OpenSSF Scorecard tool against
// a repository during the analysis phase.
//
// The scorecard binary (https://github.com/ossf/scorecard) must be installed
// and available on PATH. If not found, this phase is silently skipped.
//
// Execution modes (v0.27.5 — REMOTE-PRIMARY with local backstop):
//
//   - Remote mode (--repo <url>): scorecard clones the repo itself and runs
//     the FULL check set (~18 checks on a moderate repo, including
//     Code-Review, Maintained, Contributors, Branch-Protection, CI-Tests,
//     CII-Best-Practices, Signed-Releases). Measured cost: ~40 API calls
//     (32 REST + 8 GraphQL), ~25s on augurlabs/augur. GitHub repos run
//     remote FIRST.
//   - Local mode (--local <path>): scorecard runs against the retained
//     analysis clone. Measured: 0 GitHub API calls (Fuzzing and
//     Vulnerabilities still reach OSS-Fuzz and api.osv.dev), ~7s, needs no
//     token, but only ~11 checks —
//     the API-dependent checks are skipped entirely. Used as the BACKSTOP
//     when the remote attempt errors or times out (11 checks beat none),
//     and as the ONLY mode for GitLab and generic-git repos (scorecard's
//     GitLab remote support is immature).
//
// The two modes' overall scores are NOT comparable (different check sets),
// so every persisted row — checks and the __overall__ aggregate — carries a
// scorecard_mode marker ('remote' or 'local').
//
// Multi-token: GITHUB_TOKEN may be a comma-separated token list; scorecard
// round-robins the list per request. This is what makes remote mode viable
// at fleet scale — the pre-v0.27.5 single shared token slept through
// rate-limit resets for DAYS on production.
//
// Assumptions:
//   - The `scorecard` binary is installed (e.g., via `aveloxis install-tools`)
//   - It requires GITHUB_TOKEN for API-dependent checks
//   - The temp clone's origin remote must point to the actual repo URL for
//     local mode's remaining API-dependent checks (set via `git remote set-url`)
package collector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os/exec"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"

	"github.com/aveloxis/aveloxis/internal/model"
)

// ScorecardResult holds the parsed output from the scorecard tool.
type ScorecardResult struct {
	OverallScore float64          `json:"score"`
	Checks       []ScorecardCheck `json:"checks"`

	// Mode is which execution mode produced this result: "remote" or
	// "local" (v0.27.5). Remote and local overall scores are NOT
	// comparable — different check sets.
	Mode string `json:"-"`
	// Discarded is true when the run completed but its result was NOT
	// written because a local (partial) set would have replaced a
	// stored remote (complete) one — the 2026-09-12 operator rule. The
	// attempt's cost is real, so the result still carries Mode, Checks
	// and Duration for the phase log.
	Discarded bool `json:"-"`
	// APICalls is the instrumented GitHub API spend SAMPLE of the run:
	// the core + graphql used-delta measured via /rate_limit on the
	// instrument (first lent) token. Not attributable — it misses the
	// other lent tokens and includes concurrent same-token callers; see
	// rateLimitDelta. 0 for local mode (which makes no instrumented
	// calls); -1 = unknown (a probe failed, or a rate-limit window reset
	// between the probes).
	APICalls int64 `json:"-"`
	// Duration is the wall-clock time of the whole run including any
	// fallback attempt.
	Duration time.Duration `json:"-"`
}

// ScorecardCheck is a single scorecard check result.
type ScorecardCheck struct {
	Name    string   `json:"name"`
	Score   float64  // scorecard emits numbers; fractional values must not break the parse      `json:"score"`
	Reason  string   `json:"reason"`
	Details []string `json:"details,omitempty"`
}

// scorecardStore is the narrow store surface the scorecard phase needs
// (v0.25.38 role-interface pattern) — lets behavioral tests drive the
// full remote/local fallback with a fake store + fake scorecard binary.
// *db.PostgresStore satisfies it.
type scorecardStore interface {
	// ReplaceScorecard is the ONE persist operation: in a single store
	// transaction under a per-repo lock it reads the stored mode, asks
	// allow(storedMode, found) whether this run may replace the set,
	// and if so rotates the current rows to history and inserts rows.
	// written=false = refused, nothing touched. An error = nothing
	// committed; a failed mode read is an error, never "no prior set"
	// (SR-5). The collector never sequences check/rotate/insert itself
	// — that is what let a local writer rotate a concurrent remote
	// writer's complete set away (Copilot review on PR #203; SR-18).
	ReplaceScorecard(ctx context.Context, repoID int64, mode string, rows []db.ScorecardRow, allow func(storedMode string, found bool) bool) (written bool, err error)
	// StoredScorecardMode is a read-only look at the mode ReplaceScorecard
	// would read (found=false: no set stored). It decides nothing about a
	// write (the persist re-reads under its lock); RunScorecard uses it only
	// to skip a local fallback whose result the persist would refuse
	// (0.30.4). An error is not "no prior set" (SR-5).
	StoredScorecardMode(ctx context.Context, repoID int64) (mode string, found bool, err error)
}

// errScorecardModeProbe wraps a ReplaceScorecard failure so the phase
// log can say the run was not written and why. The name predates the
// fused transaction: the first cause it covered was the current-mode
// read, and a failed read is still the same class (unknowable state,
// nothing written).
var errScorecardModeProbe = errors.New("scorecard: persist transaction failed — result not written (an unknowable stored state is not 'no prior set')")

// scorecardReplaceAllowed is the D9 policy, evaluated by the store
// INSIDE its transaction: a remote (complete) run replaces anything;
// a local (partial) run never replaces a stored remote set; local over
// local/none replaces (the GitLab/generic normal path).
func scorecardReplaceAllowed(mode string) func(storedMode string, found bool) bool {
	return func(storedMode string, found bool) bool {
		return mode == "remote" || !(found && storedMode == "remote")
	}
}

// ScorecardRepoURL is the ONE rule (SR-17) for the URL scorecard is handed:
// the row's own repo_git — on a deployment whose GitHub is not github.com a
// synthesised URL names the wrong repository — and the synthesised
// host/owner/name ONLY for a row that has none. Both consumers use it: the
// scheduler's per-cycle phase and `aveloxis run-scorecard`, which had lost
// the fallback and sent `--repo ""` for such a row (Copilot review
// 5268977585).
func ScorecardRepoURL(gitURL string, plat model.Platform, owner, name string) string {
	if gitURL != "" {
		return gitURL
	}
	return fmt.Sprintf("https://%s/%s/%s", PlatformHost(plat), owner, name)
}

// ScorecardOptions bundles the inputs for RunScorecard.
type ScorecardOptions struct {
	// RepoURL is the https URL scorecard's remote mode targets
	// (e.g. https://github.com/owner/name).
	RepoURL string
	// LocalPath is the retained analysis clone; "" = no local mode
	// available (remote-only for GitHub, skip for other platforms).
	LocalPath string
	// RemotePrimary selects remote-first-with-local-backstop (GitHub).
	// False = local mode only (GitLab / generic git — scorecard's
	// GitLab remote support is immature).
	RemotePrimary bool
	// Timeout is the per-ATTEMPT wall-clock cap. <= 0 falls back to
	// 15 minutes (the config accessor default; defense in depth here
	// so a direct caller can't run unbounded).
	Timeout time.Duration
	// GithubToken is the GITHUB_TOKEN value — a comma-separated list
	// for multi-token round-robin (see ScorecardTokens). Empty on a
	// remote-primary run means remote is never attempted: local mode on
	// LocalPath, or ErrScorecardNoToken without one (v0.29.10).
	GithubToken string
	// InstrumentToken, when non-empty, enables the before/after
	// /rate_limit probe on remote attempts (measured API spend in the
	// completion log). Conventionally the FIRST pool token. Local mode
	// never probes — it makes no instrumented calls.
	InstrumentToken string
	// APIBaseURL is the GitHub REST host this deployment's keys belong to
	// (github.base_url). The API-spend probe below is an IN-PROCESS request
	// carrying a pool token, so it follows this rather than public GitHub.
	// Empty means public GitHub. The scorecard SUBPROCESS still resolves its
	// own host — that half is worklist item 34.
	APIBaseURL string

	// RateLimitURL overrides the probe endpoint (test seam);
	// "" = scorecardRateLimitURLFor(APIBaseURL), the configured base's
	// /rate_limit.
	RateLimitURL string
}

// defaultScorecardTimeout is the defense-in-depth per-attempt cap
// applied when a caller passes Timeout <= 0. Must match the
// config.ScorecardTimeout accessor default.
const defaultScorecardTimeout = 15 * time.Minute

// rateLimitWindowSeconds is the length of GitHub's primary rate-limit
// window for the core and graphql resources (one hour) — the bound
// rateLimitDelta's idle-resource exception relies on.
const rateLimitWindowSeconds = 3600

// ErrScorecardNoToken is returned by RunScorecard for a remote-primary
// (GitHub) repository when the caller has no usable GitHub token AND no
// clone to run local mode on. The loan is empty when no GitHub key is
// configured (a GitLab-only deployment still claims GitHub repos) or when
// every key is quarantined, cooling down on a secondary limit, or refused by
// GitHub until its reset (KeyPool.LendTokens lends only usable, unrefused keys). Running `scorecard --repo` with an empty GITHUB_TOKEN is
// never useful: probed 2026-09-13, scorecard goes unauthenticated, hits the
// rate limit and logs "Rate limit exceeded. Waiting 46m50s to retry", holding
// a subprocess slot for the whole per-attempt timeout. The repository is
// retried on its next cycle.
var ErrScorecardNoToken = errors.New("scorecard not run: no usable GitHub token lent (none configured, or every key quarantined, cooling down or refused) and no clone for local mode")

// ErrScorecardRemoteSetKept is returned by RunScorecard when the remote
// attempt failed and the local fallback was not run because the store holds
// a complete remote set, which a local result may not replace
// (scorecardReplaceAllowed). The stored set stays; the repository is tried
// again on its next cycle. It wraps nothing; the error that carries it also
// wraps the remote attempt's error. RunScorecard logs the WARN itself.
//
// Measured on 2026-12-20 (worklist §20 item 2): in 20 hours 24 of the 25
// local fallbacks that finished were discarded for this reason, and 19 more
// ran into the 15-minute cap first (4.8 worker-hours for one stored result).
var ErrScorecardRemoteSetKept = errors.New("scorecard local fallback not run: a complete remote set is stored, which a local result may not replace")

// ScorecardAPICallsBasis labels every api_calls_used log value: a
// /rate_limit used-delta on ONE token (the instrument token), which is a
// sample biased both ways — not the run's attributable spend
// (rateLimitDelta has the details). One spelling for every log site.
const ScorecardAPICallsBasis = "instrument_token_sample"

// remoteScorecardSupported reports whether the pool token may be lent to the
// scorecard subprocess at all on this deployment — remote mode, and the
// local arms too (lentToken in RunScorecard).
//
// The subprocess resolves its own host from the repo URL and its environment;
// nothing we pass routes it. So on a deployment whose github.base_url is not
// public GitHub, lending it a key would hand an Enterprise token to whatever
// host it decides to call (v0.29.57, Copilot review 5260880711). Remote mode
// is refused there instead, and a repo with an analysis clone still gets a
// local run — the same treatment GitLab and generic-git repos already have.
//
// Teaching the subprocess about an Enterprise host is worklist item 34; it
// needs that tool's env contract, which is not ours to assume.
func remoteScorecardSupported(baseURL string) bool {
	return platform.IsPublicGitHubBase(baseURL)
}

// scorecardRateLimitURLFor is that endpoint on the deployment's own host.
// The probe carries a pool token, so it must not go to a host the
// configuration did not name (v0.29.57). ONE derivation, because both option
// sites need it: the scheduler's per-repo attempt and `aveloxis
// run-scorecard`.
func scorecardRateLimitURLFor(baseURL string) string {
	return strings.TrimRight(platform.GitHubAPIBaseOrPublic(baseURL), "/") + "/rate_limit"
}

// ScorecardTokens builds scorecard's comma-separated GITHUB_TOKEN value
// from the key pool (v0.27.5). count 0 = every usable token (not
// invalidated, quarantined, cooling down or refused — KeyPool.LendTokens); N>0 =
// the N least-borrowed of those. Empty when there are none. Returns the joined list, the first token
// (used for the /rate_limit instrumentation probe), and the release the
// caller MUST invoke once the subprocess has exited.
//
// 2026-09-12: the tokens are BORROWED through KeyPool.LendTokens rather
// than copied out with the retired AllTokens — a subprocess cannot hold
// a Go lease, so its use is accounted (which keys, how many concurrent
// borrowers) instead of invisible. Still no in-flight lease: scorecard
// paces itself across the set, and its ~40 calls over ~25 s are
// negligible per key; the point is that the pool KNOWS.
func ScorecardTokens(pool *platform.KeyPool, count int) (joined, first string, release func()) {
	if pool == nil {
		return "", "", func() {}
	}
	tokens, release := pool.LendTokens(count)
	if len(tokens) == 0 {
		release()
		return "", "", func() {}
	}
	return strings.Join(tokens, ","), tokens[0], release
}

// lentTokenHashes names the tokens lent to a scorecard attempt by the key
// pool's token_hash (platform.TokenHash), never by any character of the
// token (worklist item 79; CodeQL alert 201). joined is the
// comma-separated GITHUB_TOKEN value.
func lentTokenHashes(joined string) []string {
	if joined == "" {
		return nil
	}
	parts := strings.Split(joined, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p != "" {
			out = append(out, platform.TokenHash(p))
		}
	}
	return out
}

// RunScorecard executes the OpenSSF Scorecard tool against a repo and
// stores results in repo_deps_scorecard. Requires the `scorecard` binary
// on PATH (silently skipped otherwise).
//
// Mode selection (v0.27.5; empty-token arm v0.29.10; host arm v0.29.57):
//   - RemotePrimary on a github.base_url that is not public GitHub: remote
//     is never attempted and no token is lent in ANY mode (the subprocess
//     resolves its own host — remoteScorecardSupported); a retained clone
//     gets a local run without a token, no clone → nil, nil. The WARN
//     fires either way.
//   - RemotePrimary (GitHub) with a lent token: remote attempt first; on
//     error or per-attempt timeout, fall back to local mode when a clone
//     path exists — 11 checks beat none. No clone → the remote error
//     surfaces.
//   - RemotePrimary with NO token (none configured, or every key resting):
//     remote is never attempted — local mode at once on the clone, or
//     ErrScorecardNoToken without one.
//   - Local-only (GitLab / generic git): local mode only. No clone →
//     skipped with an INFO log (scorecard's GitLab remote support is
//     immature; running --repo against non-GitHub hosts is not useful).
func RunScorecard(ctx context.Context, store scorecardStore, repoID int64, opts ScorecardOptions, logger *slog.Logger) (*ScorecardResult, error) {
	// The URL goes to a subprocess as --repo, and into its logs. A URL
	// carrying credentials is refused before the install check, so the
	// contract does not depend on what is on PATH (v0.29.57, Copilot review
	// 5261384568). The store refuses such a URL on write; this arm is for
	// rows that predate that refusal, and FacadeCollector.CollectRepo has
	// the same arm for the same rows.
	if err := platform.RefuseURLUserinfo(opts.RepoURL); err != nil {
		logger.Error("scorecard not run: repo URL carries credentials", "repo_id", repoID, "error", err)
		return nil, fmt.Errorf("scorecard repo %d: %w", repoID, err)
	}
	// Check if scorecard is installed.
	scorecardPath, err := exec.LookPath("scorecard")
	if err != nil {
		logger.Info("scorecard not installed, skipping OpenSSF Scorecard analysis",
			"install", "aveloxis install-tools")
		return nil, nil
	}
	// The outbound-address rule (0.29.132), after the installed check so a
	// host without scorecard logs nothing here: scorecard reaches the
	// repository's forge host itself, a subprocess the check cannot pin,
	// and whose own clone (go-git) follows redirects the rule never sees —
	// the stated residual (SECURITY.md). WARN: prelim's ERROR already named
	// the key for this job.
	if err := refuseWithRetry(ctx, opts.RepoURL); err != nil {
		if ctx.Err() != nil {
			return nil, err // a stop during the name's resolution is not a failure
		}
		if errors.Is(err, platform.ErrPrivateAddress) {
			logger.Warn("scorecard not run: repository host is a private address", "repo_id", repoID, "error", err)
			return nil, fmt.Errorf("scorecard repo %d: %w", repoID, err)
		}
		// A resolver failure past the ladder is not a refusal (round 6): its
		// own text, and scorecard's own run would have failed the same way.
		return nil, fmt.Errorf("scorecard repo %d: repository host did not resolve: %w", repoID, err)
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = defaultScorecardTimeout
	}
	start := time.Now()
	// Repo URLs originate from operator/user input (add-repo, web GUI).
	// slog's TextHandler quote-escapes attribute values so log forgery
	// is not actually possible, but scrubbing CR/LF at user-influenced
	// log sites is the house defense-in-depth pattern (see
	// internal/api/logsafe.go, internal/web truncateForLog). v0.27.10.
	safeRepoURL := scrubLogValue(opts.RepoURL)

	// The loan travels ONLY to a host it belongs to. invokeScorecard
	// exports it as GITHUB_TOKEN on every invocation, and local mode
	// rewrites the clone's origin so the subprocess can reach the forge for
	// its API-dependent checks — so on a deployment whose github.base_url
	// is not public GitHub, an Enterprise token would reach a process that
	// picks its own host through the LOCAL arms too, not just remote mode
	// (v0.29.57, Copilot review 5260961848). Decided once, here, for every
	// arm below; the pure-local checks need no token.
	lentToken := opts.GithubToken
	if !remoteScorecardSupported(opts.APIBaseURL) {
		lentToken = ""
	}

	// runLocal is the one local-mode attempt shape (invoke on the clone,
	// persist, no API instrumentation) shared by local-only platforms and
	// the empty-loan arm below (SR-17).
	runLocal := func() (*ScorecardResult, error) {
		raw, localErr := invokeScorecard(ctx, scorecardPath, repoID, opts.RepoURL, opts.LocalPath, timeout, lentToken, logger)
		if localErr != nil {
			return nil, localErr
		}
		return finishScorecard(ctx, store, repoID, raw, "local", 0, time.Since(start), logger)
	}

	if opts.RemotePrimary && !remoteScorecardSupported(opts.APIBaseURL) {
		// See remoteScorecardSupported: the subprocess would choose its own
		// host for a token that belongs to this deployment's.
		logger.Warn("scorecard remote mode skipped — github.base_url is not public GitHub and the scorecard subprocess resolves its own host, so the API token is not lent to it in any mode; a retained clone gets a local run without it (worklist 34)",
			"repo_id", repoID, "url", platform.RedactURLUserinfo(safeRepoURL), "api_base", platform.RedactURLUserinfo(opts.APIBaseURL))
		if opts.LocalPath == "" {
			return nil, nil
		}
		return runLocal()
	}

	if !opts.RemotePrimary {
		// Local-only platforms (GitLab, generic git).
		if opts.LocalPath == "" {
			logger.Info("scorecard skipped — local-only platform with no analysis clone",
				"repo_id", repoID, "url", platform.RedactURLUserinfo(safeRepoURL))
			return nil, nil
		}
		return runLocal()
	}

	// v0.29.10: a remote-primary run needs a token. The caller's loan is
	// empty when no GitHub key is configured or every one is quarantined
	// or cooling down, and
	// `scorecard --repo` without one sleeps out the rate limit for the
	// whole per-attempt timeout (ErrScorecardNoToken). Decided HERE, the
	// layer that owns mode selection, so neither caller can reach it.
	if lentToken == "" {
		if opts.LocalPath == "" {
			logger.Warn("scorecard not run — no usable GitHub token lent (none configured, or every key quarantined, cooling down or refused) and no clone for local mode; retried next cycle",
				"repo_id", repoID, "url", platform.RedactURLUserinfo(safeRepoURL))
			return nil, ErrScorecardNoToken
		}
		logger.Warn("scorecard: no usable GitHub token lent (none configured, or every key quarantined, cooling down or refused) — running local mode on the retained clone instead of remote",
			"repo_id", repoID, "url", platform.RedactURLUserinfo(safeRepoURL))
		return runLocal()
	}

	// Remote-primary (GitHub): --repo first, instrumented.
	rlURL := opts.RateLimitURL
	if rlURL == "" {
		rlURL = scorecardRateLimitURLFor(opts.APIBaseURL)
	}
	before := fetchRateLimitSnapshot(ctx, rlURL, opts.InstrumentToken, logger)
	raw, remoteErr := invokeScorecard(ctx, scorecardPath, repoID, opts.RepoURL, "", timeout, lentToken, logger)
	apiCalls := int64(0)
	if opts.InstrumentToken != "" {
		after := fetchRateLimitSnapshot(ctx, rlURL, opts.InstrumentToken, logger)
		apiCalls = rateLimitDelta(before, after)
	}
	if remoteErr == nil {
		return finishScorecard(ctx, store, repoID, raw, "remote", apiCalls, time.Since(start), logger)
	}

	if opts.LocalPath == "" {
		// No local backstop available (the bulk run-scorecard pass, or
		// a repo whose analysis clone was not retained).
		return nil, remoteErr
	}

	if errors.Is(remoteErr, context.Canceled) {
		return nil, remoteErr // shutdown mid-remote: no fallback on a dead ctx (pass 35)
	}
	// 0.30.4 (worklist §20 item 2): a local result over a stored remote set
	// is refused by the persist (scorecardReplaceAllowed, the same rule
	// asked here), so the fallback runs only when the store holds a local set
	// or none. A probe that fails says nothing (SR-5): the fallback runs as
	// before and the persist decides under its lock.
	// A stop is judged on ctx alone (review round 1, A6): a probe error that
	// says Canceled while ctx is alive is a probe error like any other.
	storedMode, storedFound, probeErr := store.StoredScorecardMode(ctx, repoID)
	switch {
	case ctx.Err() != nil:
		return nil, ctx.Err() // a stop during the probe is not a failure
	case probeErr == nil && !scorecardReplaceAllowed("local")(storedMode, storedFound):
		// The failed remote attempt's measured spend goes on this line: no
		// result carries it to the phase line (review round 1, A1).
		logger.Warn("scorecard remote attempt failed — local fallback not run: a complete remote set is stored, which a local result may not replace; the stored set is kept and the repository is tried again next cycle",
			"repo_id", repoID, "url", platform.RedactURLUserinfo(safeRepoURL), "error", remoteErr,
			"api_calls_used", apiCalls, "api_calls_basis", ScorecardAPICallsBasis)
		return nil, fmt.Errorf("%w (remote attempt: %w)", ErrScorecardRemoteSetKept, remoteErr)
	case probeErr != nil:
		logger.Warn("scorecard: the stored set's mode could not be read — running the local fallback as before; the persist decides whether it is written",
			"repo_id", repoID, "error", probeErr)
	}
	// Local backstop: 11 checks beat none. Fresh per-attempt timeout.
	logger.Warn("scorecard remote attempt failed — falling back to local mode",
		"repo_id", repoID, "url", platform.RedactURLUserinfo(safeRepoURL), "error", remoteErr)
	raw, localErr := invokeScorecard(ctx, scorecardPath, repoID, opts.RepoURL, opts.LocalPath, timeout, lentToken, logger)
	if localErr != nil {
		return nil, fmt.Errorf("scorecard remote attempt failed (%v); local fallback also failed: %w", remoteErr, localErr)
	}
	return finishScorecard(ctx, store, repoID, raw, "local", apiCalls, time.Since(start), logger)
}

// finishScorecard persists a successful attempt (subject to the
// partial-never-replaces-complete gate in persistScorecard) and emits
// the completion log with the instrumented API spend. The only error it
// can return is a failed persist transaction (errScorecardModeProbe) —
// the run happened, but its result was not written. RunScorecard
// returns that error directly: a store failure after a successful
// remote run is NOT a remote failure and never triggers the local
// backstop (pinned by TestScorecardPersistFailureAfterRemoteSuccessDoesNotFallBack).
func finishScorecard(ctx context.Context, store scorecardStore, repoID int64, raw *scorecardOutput, mode string, apiCalls int64, duration time.Duration, logger *slog.Logger) (*ScorecardResult, error) {
	result, err := persistScorecard(ctx, store, repoID, raw, mode, logger)
	if err != nil {
		return nil, err
	}
	result.APICalls = apiCalls
	result.Duration = duration

	logger.Info("scorecard complete",
		"repo_id", repoID,
		"mode", mode,
		"overall_score", raw.Score,
		"checks", len(result.Checks),
		"written", !result.Discarded,
		"api_calls_used", apiCalls,
		// The number above is a one-token sample, not this run's
		// attributable spend (rateLimitDelta); say so where it is read.
		"api_calls_basis", ScorecardAPICallsBasis,
		"duration", duration)
	return result, nil
}

// invokeScorecard is the INVOKE half of the v0.27.5 split: build the
// scorecard command for one mode, run it under a per-attempt wall-clock
// timeout, and parse the JSON output. It never touches the database —
// persistScorecard is the other half, so the remote/local fallback can
// compose attempts freely.
//
// localPath selects the mode: non-empty = local (--local localPath),
// empty = remote (--repo repoURL).
func invokeScorecard(ctx context.Context, scorecardPath string, repoID int64, repoURL string, localPath string, timeout time.Duration, githubToken string, logger *slog.Logger) (out *scorecardOutput, invokeErr error) {
	// Per-attempt wall-clock cap (v0.27.5). The pre-v0.27.5 remote
	// mode could hang for DAYS: scorecard sleeps through rate-limit
	// resets when its token is drained. On expiry cmd.Cancel SIGKILLs
	// the whole process group.
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	// Per-ATTEMPT outcome log (2026-09-11, F2). "scorecard complete"
	// fires once, only on success, for the whole remote-then-local
	// sequence — so a repo that burned a full remote timeout before
	// succeeding locally looked identical to one that succeeded
	// immediately, and a repo that failed both attempts logged no cost
	// at all. Measured consequence: 4,608 repos hit the full 15-minute
	// cap in 5.2 days (~1,152 worker-hours, ~18% of collection
	// capacity) and the log could neither count nor attribute it.
	//
	// Named returns + one deferred site so every exit path reports,
	// including the ones that return early. timed_out separates the
	// wall-clock cohort from parse failures — different causes,
	// different fixes.
	attemptMode := "remote"
	if localPath != "" {
		attemptMode = "local"
	}
	attemptStart := time.Now()
	defer func() {
		logger.Info("scorecard attempt",
			"repo_id", repoID,
			"mode", attemptMode,
			"ok", invokeErr == nil,
			"timed_out", errors.Is(attemptCtx.Err(), context.DeadlineExceeded),
			"duration", time.Since(attemptStart),
			"timeout_cap", timeout,
			"lent_tokens", lentTokenHashes(githubToken), // worklist item 79
			"error", invokeErr)
	}()

	var cmd *exec.Cmd
	if localPath != "" {
		// Local mode: run against existing clone. The temp clone's
		// origin points to the bare repo (a local path), not to the
		// actual GitHub/GitLab URL. Fix it so scorecard can resolve
		// the remote for any API-dependent checks that still run
		// locally. Failure is non-fatal: the pure-local checks
		// (Binary-Artifacts, Pinned-Dependencies, ...) work regardless,
		// and the mode decision belongs to the CALLER (v0.27.5) — the
		// invoke half never silently switches modes.
		if err := setRemoteOrigin(attemptCtx, localPath, repoURL); err != nil {
			if errors.Is(err, context.Canceled) {
				return nil, err // shutdown, not a failure (pass 36)
			}
			logger.Warn("failed to set remote origin for local scorecard — proceeding with local checks only",
				"repo_id", repoID, "error", err)
		}
		logger.Info("running OpenSSF Scorecard (local mode)", "repo_id", repoID, "path", localPath)
		cmd = exec.CommandContext(attemptCtx, scorecardPath,
			"--local", localPath,
			"--format", "json",
		)
	} else {
		logger.Info("running OpenSSF Scorecard (remote mode)", "repo_id", repoID, "url", platform.RedactURLUserinfo(repoURL))
		cmd = exec.CommandContext(attemptCtx, scorecardPath,
			"--repo", repoURL,
			"--format", "json",
		)
	}

	// Scorecard's report names files of the repository in its details, so
	// its size is the repository's to choose: taken up to
	// scorecardOutputMaxBytes and refused past it (0.29.215). Its stderr is
	// kept as a bounded head and tail.
	stdout := &cappedOutput{max: scorecardOutputMaxBytes}
	stderr := newBoundedCapture()
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	// Scorecard needs GITHUB_TOKEN for API-dependent checks. May be a
	// comma-separated multi-token list (round-robined per request).
	cmd.Env = append(cmd.Environ(), "GITHUB_TOKEN="+githubToken)

	// v0.23.3: process-group cleanup. Same shape as scancode runOne.
	// scorecard spawns its own git subprocess (in remote mode) plus
	// various check probes that survive as orphans when only the
	// immediate child is killed via ctx cancel. groupKilled puts the
	// whole subprocess tree into its own pgid, kills the group on ctx
	// cancel and bounds the post-cancel block (one shared block since
	// v0.29.68 review round 14). Operator-reported on 2026-05-21:
	// scorecard ghosts consume CPU and memory after aveloxis stop.
	groupKilled(cmd)

	// v0.23.7: split cmd.Run into Start + Wait so we have a PID for
	// the deferred straggler kill. The v0.23.3 cmd.Cancel only fires
	// on ctx-cancel while Wait is blocked; if scorecard exits
	// normally before ctx cancels, its leftover children (git
	// subprocess in remote mode, git-lfs, check-probe spawns)
	// survive. defer syscall.Kill(-pid, SIGKILL) catches them on
	// function exit. Idempotent — ESRCH on an already-dead pgid is
	// harmless.
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("starting scorecard: %w", err)
	}
	pid := cmd.Process.Pid
	defer syscall.Kill(-pid, syscall.SIGKILL)
	runErr := cmd.Wait()

	// Parse the JSON output regardless of exit code. Scorecard exits with
	// status 1 when individual checks fail (e.g., invalid YAML in workflow
	// files), but still produces valid JSON with scores for successful checks.
	// Only error if there's no parseable output at all.
	if stdout.Over() {
		return nil, fmt.Errorf("scorecard wrote more than %d bytes of report: %w", scorecardOutputMaxBytes, errOutputPastBound)
	}
	var raw scorecardOutput
	if err := json.Unmarshal(stdout.Bytes(), &raw); err != nil {
		if errors.Is(attemptCtx.Err(), context.DeadlineExceeded) {
			// stderr often carries the reason a run went long (rate-limit
			// waits, a check retrying) right up to the SIGKILL, so it is
			// the cheapest evidence available for the 4,608-repo
			// timeout cohort.
			return nil, fmt.Errorf("scorecard timed out after %v (wall-clock cap): %w: %s",
				timeout, attemptCtx.Err(), tailForError(stderr.String()))
		}
		if runErr != nil {
			return nil, fmt.Errorf("scorecard failed: %w: %s", execErr(attemptCtx, runErr), tailForError(stderr.String()))
		}
		// Exit 0 with unparseable stdout — the 2,492-repo cohort of the
		// 2026-09-11 analysis. This arm used to drop stderr on the
		// floor while its sibling above appended it, so for those repos
		// there was no evidence at all of what scorecard said. The
		// subprocess exiting 0 is exactly what makes stderr the only
		// remaining witness. stdout_bytes disambiguates "produced
		// nothing" from "produced something malformed".
		return nil, fmt.Errorf("parsing scorecard output (stdout_bytes=%d): %w: %s",
			stdout.Len(), err, tailForError(stderr.String()))
	}
	return &raw, nil
}

// scorecardStderrTailBytes bounds how much of a failed attempt's stderr
// rides along in the returned error. Scorecard is chatty when a run goes
// wrong (one line per retried check), and these errors reach
// collection_queue.last_error and the application log — an unbounded
// tail would be a per-repo blob in both. The TAIL, not the head: the
// operative message is the last thing written before the process gave
// up or was killed.
const scorecardStderrTailBytes = 2048

// tailForError trims stderr to the last scorecardStderrTailBytes,
// marking the truncation so a reader is never misled into thinking the
// captured fragment is the whole story.
func tailForError(s string) string {
	s = strings.TrimSpace(s)
	if len(s) <= scorecardStderrTailBytes {
		return s
	}
	return "...[truncated " + strconv.Itoa(len(s)-scorecardStderrTailBytes) + " bytes]... " +
		s[len(s)-scorecardStderrTailBytes:]
}

// persistScorecard is the PERSIST half of the v0.27.5 split: rotate the
// previous snapshot to history, store the __overall__ aggregate under
// the reserved row name (db.ScorecardOverallName — never mixed into the
// checks), then store each check row. Every row carries the mode
// marker, because remote and local check sets are not comparable.
//
// 2026-09-12 — a partial run never replaces a complete set (operator
// rule). Keyed on the stored scorecard_mode, not on check counts:
//
//	new run | stored | action
//	remote  | any    | replace (the best obtainable set)
//	local   | remote | REFUSE — keep the stored set, result.Discarded
//	local   | local  | replace (no better data exists; GitLab/generic
//	        | none   | are local-only, so this is their normal path)
//
// Before this the rotation was unconditional, so a 15-minute remote
// timeout followed by a successful local fallback replaced an 18-check
// set with an 11-check one — 10,214 repos on a production fleet held that
// 7-check deficit. Mode is the discriminator so the rule survives
// scorecard adding or removing a check, and needs no platform case.
// A probe ERROR is not "no prior set" (SR-5): nothing is written.
func persistScorecard(ctx context.Context, store scorecardStore, repoID int64, raw *scorecardOutput, mode string, logger *slog.Logger) (*ScorecardResult, error) {
	result := &ScorecardResult{
		OverallScore: raw.Score,
		Mode:         mode,
	}
	// The aggregate ("headline") score under the reserved __overall__
	// row name — v0.27.4; one decimal, matching scorecard's own output —
	// then each check as a row with its full details as JSONB.
	rows := make([]db.ScorecardRow, 0, 1+len(raw.Checks))
	rows = append(rows, db.ScorecardRow{Name: db.ScorecardOverallName, Score: fmt.Sprintf("%.1f", raw.Score)})
	for _, check := range raw.Checks {
		result.Checks = append(result.Checks, ScorecardCheck{
			Name: check.Name, Score: check.Score, Reason: check.Reason, Details: check.Details,
		})
		detailsJSON, _ := json.Marshal(check)
		rows = append(rows, db.ScorecardRow{
			Name: check.Name, Score: strconv.FormatFloat(check.Score, 'f', -1, 64), Details: detailsJSON,
		})
	}

	written, err := store.ReplaceScorecard(ctx, repoID, mode, rows, scorecardReplaceAllowed(mode))
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			logger.Warn("scorecard persist failed — result NOT written",
				"repo_id", repoID, "mode", mode, "error", err)
		}
		return nil, fmt.Errorf("%w: %w", errScorecardModeProbe, err)
	}
	if !written {
		result.Discarded = true
		logger.Info("scorecard degraded run discarded — prior complete set retained",
			"repo_id", repoID, "run_mode", mode, "stored_mode", "remote",
			"run_checks", len(raw.Checks))
	}
	return result, nil
}

// setRemoteOrigin sets the git remote origin URL on a local clone so scorecard
// can resolve the remote for API-dependent checks. The temp clone's origin
// initially points to the bare repo (a local path), which scorecard can't use
// to determine the GitHub/GitLab API endpoint.
func setRemoteOrigin(ctx context.Context, repoPath, remoteURL string) error {
	cmd := exec.CommandContext(ctx, "git", "remote", "set-url", "origin", remoteURL)
	cmd.Dir = repoPath
	stderr := newBoundedCapture()
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("git remote set-url failed: %w: %s", execErr(ctx, err), stderr.String())
	}
	return nil
}

// rateLimitSnapshot is one before/after observation of the first
// token's GitHub API usage.
type rateLimitSnapshot struct {
	coreUsed     int64
	coreReset    int64 // the core window's reset epoch — identifies the window
	graphqlUsed  int64
	graphqlReset int64
	ok           bool
}

// fetchRateLimitSnapshot GETs the GitHub /rate_limit endpoint with the
// given token and returns the used-counters for the core + graphql
// resources. NON-FATAL by contract: any failure (network, non-200,
// parse) returns ok=false and the run proceeds uninstrumented —
// instrumentation must never sink a scorecard run. The call itself is
// free (GitHub does not count /rate_limit against the rate limit).
func fetchRateLimitSnapshot(ctx context.Context, url, token string, logger *slog.Logger) rateLimitSnapshot {
	if token == "" {
		return rateLimitSnapshot{}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		logger.Debug("rate_limit probe: build request failed", "error", err)
		return rateLimitSnapshot{}
	}
	req.Header.Set("Authorization", "token "+token)
	req.Header.Set("X-GitHub-Api-Version", platform.GitHubAPIVersion) // every GitHub REST request pins the version (worklist item 15)
	// v0.29.12: the probe carries a pool token and never follows a redirect
	// — Go's default policy re-sends Authorization to the same domain AND its
	// subdomains, including on an https→http downgrade, and the probe only
	// wants the endpoint's own 200; a 3xx falls through to the non-200 arm
	// below (an unknown sample).
	client := &http.Client{
		Timeout:       10 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	resp, err := client.Do(req)
	if err != nil {
		logger.Debug("rate_limit probe failed (non-fatal)", "error", err)
		return rateLimitSnapshot{}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		logger.Debug("rate_limit probe: unexpected status (non-fatal)", "status", resp.StatusCode)
		return rateLimitSnapshot{}
	}
	var body struct {
		Resources struct {
			Core struct {
				Used  int64 `json:"used"`
				Reset int64 `json:"reset"`
			} `json:"core"`
			GraphQL struct {
				Used  int64 `json:"used"`
				Reset int64 `json:"reset"`
			} `json:"graphql"`
		} `json:"resources"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		logger.Debug("rate_limit probe: decode failed (non-fatal)", "error", err)
		return rateLimitSnapshot{}
	}
	return rateLimitSnapshot{
		coreUsed:     body.Resources.Core.Used,
		coreReset:    body.Resources.Core.Reset,
		graphqlUsed:  body.Resources.GraphQL.Used,
		graphqlReset: body.Resources.GraphQL.Reset,
		ok:           true,
	}
}

// rateLimitDelta computes api_calls_used from two snapshots, or -1 =
// unknown when either probe failed (non-fatal per the instrumentation
// contract), when a resource's rate-limit window rolled over between the
// probes, or when the difference is negative.
//
// The window check (Copilot review round 2 on PR #203): GitHub's `used`
// counter restarts when the window resets, so a run straddling a reset
// produced a negative number, or a plausible-looking wrong one. A
// window is identified by its `reset` epoch. The one exception is a
// resource that was idle at the first probe (used 0): it has no window
// yet and GitHub reports a reset that floats with the clock (probe time
// + the window length), so a moved epoch there is not by itself a
// rollover. The window the run opens starts after that probe and so
// resets less than one window length after the floating value; any
// later window resets at least one window length after it. So the idle
// case is accepted only inside that bound — scorecard_timeout_minutes
// has no upper clamp, and a run that outlived its window would
// otherwise report the second window's count as the whole run's.
//
// The value is a SAMPLE of one token, NOT this run's attributable spend,
// and it is biased in both directions: it misses the calls scorecard
// spreads onto the other tokens of a multi-token GITHUB_TOKEN, and it
// includes any calls the pool's collectors (or a concurrent scorecard
// run) made with the same token inside the run. It answers "is scorecard
// spend in the tens or the thousands", not "how many calls did it make".
// Exact attribution would need either exclusive tokens (taken out of the
// pool for the run's duration) or a usage report from the subprocess,
// which scorecard does not emit.
func rateLimitDelta(before, after rateLimitSnapshot) int64 {
	if !before.ok || !after.ok {
		return -1
	}
	sameWindow := func(beforeUsed, beforeReset, afterReset int64) bool {
		if beforeReset == afterReset {
			return true
		}
		return beforeUsed == 0 && afterReset-beforeReset < rateLimitWindowSeconds
	}
	if !sameWindow(before.coreUsed, before.coreReset, after.coreReset) ||
		!sameWindow(before.graphqlUsed, before.graphqlReset, after.graphqlReset) {
		return -1
	}
	core := after.coreUsed - before.coreUsed
	graphql := after.graphqlUsed - before.graphqlUsed
	if core < 0 || graphql < 0 {
		return -1
	}
	return core + graphql
}

// scorecardOutputMaxBytes is the most of a scorecard report that is taken.
// PROVISIONAL. A report is one record per check (about twenty) with its
// details; the reports seen are tens of kilobytes, and a check lists at
// most the files it found. Sixteen mebibytes is some hundreds of times the
// ordinary report; past it the run fails by name and nothing is stored.
const scorecardOutputMaxBytes = 16 << 20

// scorecardOutput is the JSON structure output by `scorecard --format json`.
type scorecardOutput struct {
	Score  float64 `json:"score"`
	Checks []struct {
		Name    string   `json:"name"`
		Score   float64  `json:"score"` // fractional check scores must not break the parse
		Reason  string   `json:"reason"`
		Details []string `json:"details"`
	} `json:"checks"`
}
