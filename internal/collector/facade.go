// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package collector — facade.go implements git-based commit collection.
//
// This is the equivalent of Augur's "facade worker". It clones a repository
// (or fetches updates), then parses `git log` output to populate the commits,
// commit_parents, and commit_messages tables.
//
// The facade phase runs AFTER the API phases (issues, PRs, events, messages)
// because API data is needed first for contributor resolution of commit emails.
package collector

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// FacadeCollector handles git clone/fetch + log parsing for commit data.
type FacadeCollector struct {
	store        *db.PostgresStore
	logger       *slog.Logger
	repoDir      string // base directory for cloned repos
	affiliations *db.AffiliationResolver
	// replaceCommitDaily is a test-only seam over store.ReplaceRepoCommitDaily
	// (nil in production, pinned by TestReplaceCommitDailySeamIsTestOnly):
	// the tests inject a failed or stopped replace.
	replaceCommitDaily func(ctx context.Context, repoID int64, rows []db.CommitDailyRow, trim bool) error
}

// NewFacadeCollector creates a facade collector. repoDir is the base directory
// where repos will be cloned (e.g., /tmp/aveloxis-repos).
func NewFacadeCollector(store *db.PostgresStore, logger *slog.Logger, repoDir string) *FacadeCollector {
	return &FacadeCollector{
		store:        store,
		logger:       logger,
		repoDir:      repoDir,
		affiliations: db.NewAffiliationResolver(store),
	}
}

// FacadeResult summarizes the outcome of a facade collection run.
type FacadeResult struct {
	Commits        int
	CommitMessages int
	Errors         []error
	// deferredParents holds the parent edges of this walk whose parent
	// commit was not in the child's own write batch. parseGitLog writes
	// them once the walk has stored every commit (see insertCommitBatch,
	// phase 3).
	deferredParents []commitParentEdge
	// CloneOK is set when the clone or fetch succeeded — the forge answered
	// whatever the later phases do (review round 1 F4: the scheduler clears
	// a stored forge notice on it, not on the whole facade's error).
	CloneOK bool
	// FirstCommitAt / LastCommitAt bound the author timestamps of the
	// commit rows this run PROVED written (a batch that succeeded, or each
	// fallback row that did — SR-3); zero when it wrote none. CollectRepo
	// folds them into repos.first_commit_at / last_commit_at (O11 option 2).
	FirstCommitAt, LastCommitAt time.Time
	// commitDaily folds the commits this run PROVED written by UTC day of
	// the author timestamp and author email (summary/49): CollectRepo
	// replaces the repository's repo_commit_daily rows with it after a
	// completed walk. A NULL author timestamp buckets nowhere.
	commitDaily map[commitDayKey]int
	// EmptyDefaultBranch is set when the default branch resolved to no
	// commit (v0.29.58): the numstat pass completed with nothing to walk,
	// and the whitespace phase has nothing to walk either — CollectRepo
	// skips it at INFO instead of letting its rev-parse fail at WARN.
	EmptyDefaultBranch bool
	// CommitWriteFailures counts commit ROWS that failed to persist and
	// were swallowed (warn-and-continue) — the batch path's per-row
	// fallback failures and its ctx-cancel bail. v0.27.107 (ultrareview
	// round 2, bug_005): the v0.27.106 whitespace-phase gate checked
	// result.Errors, but insertCommitBatch never returned non-nil for a
	// DB failure, so the gate was decorative (since pass 37 the ONE
	// exception is a batch write cut off by shutdown, which returns
	// ctx.Err() — and CollectRepo exits before the gate on that path).
	// The whitespace phase gates
	// on this counter instead — stamping the marker over missing commit
	// rows would exclude them from every future incremental walk.
	// Message/parent write failures deliberately don't count: they
	// don't remove commits rows, which is all the whitespace join needs.
	CommitWriteFailures int

	// NewCommitRows counts commit-file rows this walk INSERTED (not ones
	// already present). When it is non-zero and the walk's daily fold was
	// not recorded completely (failed, stopped, or untrimmed), the
	// repository's completeness stamp is cleared
	// (invalidateUnrecordedDaily). The per-row fallback cannot tell new from
	// present and counts every row it wrote — it runs only after a failed
	// batch, and an over-count costs only a clear the next walk restamps.
	NewCommitRows int64
}

// CollectRepo clones (or fetches) the repo and parses git log for commit data.
func (f *FacadeCollector) CollectRepo(ctx context.Context, repoID int64, gitURL string) (*FacadeResult, error) {
	result := &FacadeResult{}

	// The URL goes to `git clone` on its command line and into the clone
	// log line, every cycle. A URL carrying credentials is refused before
	// either. The shared machinery refuses it (ensureClone, resolveRedirects,
	// the scancode clone, RunScorecard, the ecosyste.ms lookup), the
	// scheduler refuses the row at the job's entry (runJob), and this arm is
	// the one that logs an ERROR naming the repo (v0.29.57 fix-review rounds
	// 1–3). validateGitURL cannot do this: it accepts userinfo for the
	// SCP/ssh shapes.
	if err := platform.RefuseURLUserinfo(gitURL); err != nil {
		f.logger.Error("facade not run: repo URL carries credentials — remove the credential from repo_git",
			"repo_id", repoID, "url", platform.RedactURLUserinfo(gitURL), "error", err)
		return result, fmt.Errorf("repo %d: %w", repoID, err)
	}

	// Determine local clone path.
	clonePath := f.clonePath(repoID)

	// Clone or fetch.
	if err := f.ensureClone(ctx, gitURL, clonePath); err != nil {
		// A repository whose clone keeps failing never reaches the walk;
		// with no rows written the call only fills an unfilled row from the
		// table, so its page stops scanning (review round 3 F3).
		f.recordCommitBounds(ctx, repoID, result)
		return result, fmt.Errorf("clone/fetch: %w", err)
	}
	result.CloneOK = true

	// Whatever the walk returns from here, new commit rows whose fold is not
	// completely recorded leave the stamped picture without them: clear the
	// stamp (PR #226 review 5458301284; SR-3).
	dailyComplete := false
	defer func() {
		if result.NewCommitRows > 0 && !dailyComplete {
			f.invalidateUnrecordedDaily(ctx, repoID, result)
		}
	}()

	// Parse git log (the whole default branch, every run). The commit
	// bounds are recorded whatever the walk returned: they cover only rows
	// proven written, and with none the call only fills an unfilled row.
	parseErr := f.parseGitLog(ctx, repoID, clonePath, result)
	f.recordCommitBounds(ctx, repoID, result)
	if parseErr != nil {
		return result, fmt.Errorf("git log: %w", parseErr)
	}
	// The walk completed: the fold is recorded (summary/49) — trimmed to a
	// whole picture of the default branch when every walked commit was
	// proven written, untrimmed otherwise (recordCommitDaily). An empty
	// branch folds nothing and clears the rows.
	dailyComplete = f.recordCommitDaily(ctx, repoID, result)

	// v0.27.105: whitespace measurement (Augur parity — see
	// whitespace.go). Incremental past the stamped marker; full history
	// when unmarked. Warn-don't-fail: whitespace is a refinement of the
	// counts the numstat pass already stored, never a reason to fail
	// the facade phase.
	//
	// v0.27.106 (PR #184 review): gated on a CLEAN numstat pass. A
	// batch-insert failure leaves commit rows missing; stamping the
	// marker anyway would exclude those commits from every future
	// incremental walk once a later cycle inserts them — their
	// whitespace would stay zero forever. Skipping keeps the marker
	// empty so the next clean cycle does the full walk.
	if ctx.Err() != nil {
		return result, ctx.Err() // shutdown after the numstat pass: no gate WARN, no "complete" (pass 37)
	}
	if result.EmptyDefaultBranch {
		// v0.29.58 review round 1: the walk's rev-parse fails 128 on an
		// unborn ref, so an empty repository would have traded its facade
		// WARN for a whitespace WARN every cycle. Nothing to walk, nothing
		// to stamp; the marker stays empty for the first real commit.
		f.logger.Info("whitespace phase skipped — no commits on the default branch", "repo_id", repoID)
	} else if len(result.Errors) == 0 && result.CommitWriteFailures == 0 {
		f.runWhitespacePhase(ctx, repoID, clonePath)
	} else {
		f.logger.Warn("whitespace phase skipped — numstat pass lost commit rows; marker stays unstamped for a full walk next cycle",
			"repo_id", repoID, "numstat_errors", len(result.Errors),
			"commit_write_failures", result.CommitWriteFailures)
	}

	// dm_repo_* aggregates are NOT refreshed here. Running them per repo on
	// every collection duplicated work and dominated facade runtime on large
	// fleets. The scheduler runs RefreshAllRepoAggregates in bulk on the
	// configured matview rebuild day (see scheduler.rebuildMatviews). The
	// per-repo helpers in db/aggregates.go remain available for manual/ops use.

	return result, nil
}

func (f *FacadeCollector) clonePath(repoID int64) string {
	return BareClonePath(f.repoDir, repoID)
}

// ensureClone either fetches updates for an existing bare clone or creates a new one.
func (f *FacadeCollector) ensureClone(ctx context.Context, gitURL, path string) error {
	// Refused in the one function both clone paths share (CollectRepo and
	// RewalkWhitespace), so the URL reaches neither the clone log line nor
	// git's command line (round 3: `aveloxis rewalk-whitespace` bypassed
	// CollectRepo's arm, which stays for its ERROR naming the repo).
	if err := platform.RefuseURLUserinfo(gitURL); err != nil {
		return err
	}
	// The outbound-address rule (0.29.132), before the fetch of an existing
	// clone as before a fresh one (a clone made before the rule from a host
	// it refuses kept fetching from it every cycle, L10 round 1): the git
	// endpoint's redirect chain is walked under the rule, and what it ends
	// at is what the clone or fetch reaches (round 2).
	cloneURL, err := resolveGitEndpoint(ctx, gitURL)
	if err != nil {
		return err
	}
	// Bare repos don't have a .git subdirectory — check for HEAD file instead.
	if _, err := os.Stat(filepath.Join(path, "HEAD")); err == nil {
		// Existing bare clone found — verify it's the right repo.
		// When repo IDs are reassigned (e.g., new database pointing at the same
		// clone directory), the old clone may belong to a completely different repo.
		// Reusing it would parse the wrong git history.
		configData, _ := os.ReadFile(filepath.Join(path, "config"))
		existingURL := parseOriginURL(string(configData))
		// Either spelling is the right repository: the stored URL or the
		// git endpoint's resolved one, which origin carries after the first
		// fetch (L10 round 3: a forge whose git endpoint moves across a path
		// its web page does not would otherwise re-clone every cycle).
		if existingURL != "" && normalizeCloneURL(existingURL) != normalizeCloneURL(gitURL) && normalizeCloneURL(existingURL) != normalizeCloneURL(cloneURL) {
			f.logger.Warn("stale clone detected: origin URL mismatch, re-cloning",
				"path", path,
				"existing_url", platform.RedactURLUserinfo(existingURL),
				"expected_url", platform.RedactURLUserinfo(gitURL))
			_ = os.RemoveAll(path)
			return f.freshClone(ctx, gitURL, cloneURL, path)
		}

		if existingURL != "" && existingURL != cloneURL {
			// The git endpoint moved (or is spelled with .git where the
			// stored URL is not): the fetch below reaches origin, so origin
			// is pointed at the resolved URL first — the one place on this
			// path where a URL reaches git's argv, validated as the clone's
			// is (round 5); the fetch itself names only origin.
			if err := validateGitURL(cloneURL); err != nil {
				return fmt.Errorf("unsafe git URL rejected: %w", err)
			}
			f.logger.Info("origin URL updated to the resolved git endpoint", "path", path,
				"from", platform.RedactURLUserinfo(existingURL), "to", platform.RedactURLUserinfo(cloneURL))
			if out, serr := exec.CommandContext(ctx, "git", "-C", path, "remote", "set-url", "--", "origin", cloneURL).CombinedOutput(); serr != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				f.logger.Warn("origin URL update failed; the fetch may re-clone", "path", path, "error", serr, "output", string(out))
			}
		}

		f.logger.Info("fetching updates", "path", path)
		f.warnLeftoverMaintenanceLock(path)
		stderr, err := fetchBareClone(ctx, path)
		if err != nil {
			if ctx.Err() != nil {
				// Shutdown killed the fetch — the bare clone is intact.
				// Reading the kill as "fetch failed" deleted the clone
				// and re-cloned on the dead ctx: a kernel-class repo paid
				// a from-scratch clone on the next cycle for every stop
				// that landed here (pass 35, v0.28.18).
				return ctx.Err()
			}
			f.logger.Warn("fetch failed, re-cloning",
				"path", path, "error", err, "stderr", stderr)
			_ = os.RemoveAll(path)
			return f.freshClone(ctx, gitURL, cloneURL, path)
		}
		if complaint := gitComplaints(stderr); complaint != "" {
			// The refs advanced; what failed ran after them (in
			// practice the automatic maintenance). The clone is usable
			// and the next fetch tries again; an operator sees why
			// packs pile up.
			f.logger.Warn("fetch succeeded but git reported errors (after the refs advanced; usually its automatic maintenance)",
				"path", path, "git_errors", complaint)
		}

		// Sync HEAD to the remote's default branch. git clone --bare sets HEAD
		// at clone time and never updates it — if the remote renames its default
		// branch (e.g. master → main), git log would run against a stale ref.
		f.syncDefaultBranch(ctx, path)

		return nil
	}

	// If the directory exists but isn't a valid repo (interrupted clone), remove it.
	if _, err := os.Stat(path); err == nil {
		f.logger.Warn("removing corrupt/incomplete clone directory", "path", path)
		_ = os.RemoveAll(path)
	}

	return f.freshClone(ctx, gitURL, cloneURL, path)
}

// gitForegroundMaintenance makes a git command run its automatic
// maintenance before it returns (0.29.145). A fetch ends by starting `git
// maintenance run --auto`, detached by default: the fetch returned while a
// repack was still renaming and deleting pack files, and the analysis
// phase's copy of the pack directory, seconds later and across
// filesystems, failed on a pack that vanished under it. Both settings,
// because git before 2.47 reads only gc.autoDetach and later ones read
// maintenance.autoDetach first. Turning the maintenance off instead would
// close the same race and leave every bare clone to grow one pack per
// fetch for ever.
var gitForegroundMaintenance = []string{"-c", "gc.autoDetach=false", "-c", "maintenance.autoDetach=false"}

// fetchBareClone fetches origin into the bare clone at path and returns
// git's stderr. Its one caller is ensureClone, which resolved the endpoint
// under the outbound-address rule and pointed origin at it; the fetch
// names only origin.
//
// The maintenance runs as the fetch's child and holds its stderr, so the
// command owns a process group and a stop ends the repack with the fetch
// instead of waiting for it. The stop is SIGTERM (groupTerminated): git
// then removes its maintenance lock and temporary packs, where SIGKILL
// left objects/maintenance.lock and git skipped the clone's maintenance
// from then on (review round 1). Run returns when every member of the
// group has let go of stderr or sweptWaitDelay has passed; after a stop,
// what is still alive then is killed. Under a live context nothing is: a
// process that outlives a fetch which exited 0 may be one git is meant to
// leave running (an ssh connection it shares). A maintenance run that fails does not fail the
// fetch (git ignores its exit status), which matters because the caller
// answers a failed fetch with a from-scratch clone
// (TestFailedMaintenanceDoesNotFailTheFetch).
func fetchBareClone(ctx context.Context, path string) (string, error) {
	// Use an explicit refspec because git clone --bare does NOT create a
	// fetch refspec in the config. Without one, git fetch downloads objects
	// but never advances refs/heads/*, leaving the clone permanently stale.
	args := append([]string{"-C", path, "-c", gitNoRedirects}, gitForegroundMaintenance...)
	args = append(args, "fetch", "origin", "+refs/heads/*:refs/heads/*", "+refs/tags/*:refs/tags/*", "--prune")
	cmd := exec.CommandContext(ctx, "git", args...)
	// As the clones: no credential prompt. In its own process group git
	// could not read the terminal anyway; a prompt would stop it.
	cmd.Env = gitCloneEnv()
	groupTerminated(cmd)
	// Bounded (boundedCapture): what git and the remote print is not
	// this program's to size.
	stderr := newBoundedCapture()
	cmd.Stderr = stderr
	err := cmd.Run()
	if ctx.Err() != nil {
		sweepGroup(cmd)
	}
	if errors.Is(err, exec.ErrWaitDelay) {
		// Git exited 0 and something it started still held stderr after
		// sweptWaitDelay. The refs advanced: not a failed fetch, which
		// would cost the clone. The caller logs the note.
		_, _ = io.WriteString(stderr, "\nerror: a process git started still held its stderr "+sweptWaitDelay.String()+" after the fetch exited\n")
		err = nil
	}
	return stderr.String(), err
}

// gitMaintenanceLock is the file git holds while a maintenance run is in
// progress, relative to the bare clone.
var gitMaintenanceLock = filepath.Join("objects", "maintenance.lock")

// warnLeftoverMaintenanceLock reports a maintenance lock found before the
// fetch. A collection job is the only writer of its clone, so the lock is
// a leftover (a maintenance killed without the chance to remove it: the
// host went down, the kernel killed it, it outlasted the stop's grace) —
// or the mark of a maintenance someone else is running on the clone. Git
// does not tell the two apart and neither can this: it skips its automatic
// maintenance while the file exists, silently, so the clone gains a pack
// with every fetch. Observation only (SR-7): the operator removes the file.
func (f *FacadeCollector) warnLeftoverMaintenanceLock(path string) {
	lock := filepath.Join(path, gitMaintenanceLock)
	info, err := os.Stat(lock)
	switch {
	case err == nil:
		f.logger.Warn("git maintenance lock present before the fetch: git skips this clone's automatic maintenance while it exists; if no git maintenance is running on the clone, remove the file",
			"path", path, "lock", lock, "lock_modified", info.ModTime().UTC().Format(time.RFC3339))
	case !errors.Is(err, fs.ErrNotExist):
		f.logger.Warn("could not check for a leftover git maintenance lock", "path", path, "error", err)
	}
}

// gitComplaintMaxLines and gitComplaintMaxBytes bound what one fetch's
// complaints add to the log.
const (
	gitComplaintMaxLines = 5
	gitComplaintMaxBytes = 1000
)

// gitComplaints returns the error and fatal lines of a git command's
// stderr, bounded, for the log. A fetch that succeeded can carry them: its
// maintenance runs in the foreground and git exits 0 when it fails, so the
// exit status says nothing about the repack. For logging only; nothing is
// decided on it.
func gitComplaints(stderr string) string {
	var kept []string
	for _, line := range strings.Split(stderr, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "error:") && !strings.HasPrefix(line, "fatal:") {
			continue
		}
		if len(kept) == gitComplaintMaxLines {
			kept = append(kept, "(more)")
			break
		}
		kept = append(kept, line)
	}
	out := strings.Join(kept, "; ")
	if len(out) > gitComplaintMaxBytes {
		out = strings.ToValidUTF8(out[:gitComplaintMaxBytes], "") + " (truncated)"
	}
	return out
}

// syncDefaultBranch updates the bare clone's HEAD to match the remote's default
// branch. git clone --bare sets HEAD once at clone time; if the remote later
// renames its default branch (e.g. master → main), resolveDefaultBranch would
// return the stale ref and git log would either fail or miss commits.
func (f *FacadeCollector) syncDefaultBranch(ctx context.Context, clonePath string) {
	// git ls-remote --symref outputs a line like:
	//   ref: refs/heads/main\tHEAD
	cmd := exec.CommandContext(ctx, "git", "-C", clonePath, "-c", gitNoRedirects,
		"ls-remote", "--symref", "origin", "HEAD")
	out, err := cmd.Output()
	if err != nil {
		if ctx.Err() != nil {
			return // shutdown killed ls-remote: not a HEAD-sync failure (pass 37)
		}
		f.logger.Warn("failed to query remote HEAD", "error", err)
		return
	}
	for _, line := range strings.Split(string(out), "\n") {
		if strings.HasPrefix(line, "ref: ") {
			// "ref: refs/heads/main\tHEAD"
			parts := strings.Fields(line)
			if len(parts) >= 2 {
				remoteRef := parts[1] // e.g. "refs/heads/main"
				localCmd := exec.CommandContext(ctx, "git", "-C", clonePath,
					"symbolic-ref", "HEAD")
				localOut, _ := localCmd.Output()
				localRef := strings.TrimSpace(string(localOut))
				if localRef != remoteRef {
					f.logger.Info("default branch changed on remote, updating HEAD",
						"old", localRef, "new", remoteRef)
					setCmd := exec.CommandContext(ctx, "git", "-C", clonePath,
						"symbolic-ref", "HEAD", remoteRef)
					if err := setCmd.Run(); err != nil {
						f.logger.Warn("failed to update HEAD", "error", err)
					}
				}
			}
			return
		}
	}
}

// parseOriginURL extracts the remote.origin.url from a git config file's content.
func parseOriginURL(configContent string) string {
	inOrigin := false
	for _, line := range strings.Split(configContent, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == `[remote "origin"]` {
			inOrigin = true
			continue
		}
		if inOrigin {
			if strings.HasPrefix(trimmed, "[") {
				break // next section
			}
			if strings.HasPrefix(trimmed, "url = ") {
				return strings.TrimPrefix(trimmed, "url = ")
			}
		}
	}
	return ""
}

// normalizeCloneURL strips protocol, trailing slashes, .git suffix, and lowercases
// for URL comparison. Two URLs that point to the same repo should match after this.
func normalizeCloneURL(u string) string {
	u = strings.TrimPrefix(u, "https://")
	u = strings.TrimPrefix(u, "http://")
	u = strings.TrimPrefix(u, "git://")
	u = strings.TrimPrefix(u, "ssh://")
	return strings.ToLower(model.NormalizeRepoGitURL(u)) // the stored spelling's suffix rule (follow-up 8)
}

// freshClone clones gitURL's repository from cloneURL — the git endpoint
// ensureClone resolved under the outbound-address rule (one walk per job;
// ensureClone is its only caller, pinned). git is a subprocess, so the
// check cannot pin the address it connects to (the stated residual).
func (f *FacadeCollector) freshClone(ctx context.Context, gitURL, cloneURL, path string) error {
	if err := validateGitURL(gitURL); err != nil {
		return fmt.Errorf("unsafe git URL rejected: %w", err)
	}
	if err := validateGitURL(cloneURL); err != nil { // the resolved URL is what git is given (L4)
		return fmt.Errorf("unsafe git URL rejected: %w", err)
	}
	f.logger.Info("cloning repository", "url", platform.RedactURLUserinfo(gitURL), "clone_url", platform.RedactURLUserinfo(cloneURL), "path", path)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	stderr := newBoundedCapture()
	cmd := exec.CommandContext(ctx, "git", "-c", gitNoRedirects, "clone", "--bare", "--", cloneURL, path)
	cmd.Env = gitCloneEnv()
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		return withRemoteNotice(fmt.Errorf("%w: %s", execErr(ctx, err), stderr.String()), stderr.String())
	}
	return nil
}

// gitNoRedirects keeps git from following a redirect of its own (0.29.132,
// L10 round 1): git's http.followRedirects defaults to "initial", so a
// server answering the probe's HEAD with 200 and the clone's
// /info/refs with a 302 to a private host was never seen by the rule.
// The redirect a forge's git endpoint answers with is resolved under the
// rule instead (resolveGitEndpoint) and the resolved URL is what git is
// given, so git needs none of its own. Every network git command in this
// package carries it (the boundary test).
const gitNoRedirects = "http.followRedirects=false"

// gitUploadPackRefs is the request a clone or fetch opens with: the git
// endpoint a forge may redirect where its web page does not.
const gitUploadPackRefs = "/info/refs?service=git-upload-pack"

// resolveGitEndpoint answers the URL git is given to clone or fetch from:
// for an http or https URL, the stored URL's git endpoint followed through
// its redirects under the outbound-address rule (each hop checked by name,
// the probe's dial pinned), with the endpoint suffix removed from where the
// chain ends — GitLab answers the spelling without .git (the store strips
// it) with a 301 that the web page's HEAD never shows, so with git's own
// redirects off every GitLab clone and fetch failed (L10 round 2 of
// 0.29.132, verified live). Other schemes (git://, ssh://, SCP) have no
// redirects: the rule by name, the URL as given. A walk the forge answered
// definitively — 2xx, or a 4xx git will explain better (401, 403, 404,
// 410) — resolves; a walk that failed (the host down, a timeout, a resolver
// blip past the ladder) or ended in a 429 or 5xx is errGitEndpointUnavailable:
// the job fails without the clone being touched (L10 round 4: a probe-side
// blip on GitLab answered the bare spelling, repointed a healthy clone's
// origin at it, failed the fetch on the 301 and deleted the bare clone).
func resolveGitEndpoint(ctx context.Context, gitURL string) (string, error) {
	lower := strings.ToLower(gitURL)
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		if err := refuseWithRetry(ctx, gitURL); err != nil {
			if errors.Is(err, platform.ErrPrivateAddress) {
				return "", fmt.Errorf("clone refused: %w", err)
			}
			return "", fmt.Errorf("%w: %w", errGitEndpointUnavailable, err) // a resolver failure past the ladder, a cancel
		}
		return gitURL, nil
	}
	final, status, err := walkRedirects(ctx, strings.TrimRight(gitURL, "/")+gitUploadPackRefs, getDiscarding)
	if errors.Is(err, platform.ErrPrivateAddress) {
		return "", fmt.Errorf("clone refused: %w", err)
	}
	if err != nil {
		return "", fmt.Errorf("%w: %w", errGitEndpointUnavailable, err)
	}
	if status == http.StatusTooManyRequests || status >= http.StatusInternalServerError {
		return "", fmt.Errorf("%w: status %d", errGitEndpointUnavailable, status)
	}
	if !strings.HasSuffix(final, gitUploadPackRefs) {
		return gitURL, nil // a chain that ended elsewhere: the stored URL, and git's own error
	}
	return strings.TrimSuffix(final, gitUploadPackRefs), nil
}

// errGitEndpointUnavailable is resolveGitEndpoint's answer when the forge
// did not say where its git endpoint is: nothing is cloned, fetched or
// changed, and the job fails as a clone would have.
var errGitEndpointUnavailable = errors.New("git endpoint unavailable (not refused): the clone is left as it is; the job records it (a forge repository) or fails and retries (git-only)")

// gitCloneEnv returns environment variables for git clone commands:
//   - GIT_LFS_SKIP_SMUDGE=1: prevents LFS smudge filter failures when remote
//     objects are missing (common with free GitHub LFS quota).
//   - GIT_TERMINAL_PROMPT=0: prevents macOS keychain prompts
//     (errSecInteractionNotAllowed) when running as a background process.
func gitCloneEnv() []string {
	env := os.Environ()
	env = append(env, "GIT_LFS_SKIP_SMUDGE=1", "GIT_TERMINAL_PROMPT=0")
	return env
}

// validateGitURL checks that a URL is safe to pass to git commands.
// Rejects URLs that could be interpreted as git flags (start with "-"),
// non-network schemes (file://), and URLs containing control characters.
func validateGitURL(u string) error {
	if u == "" {
		return fmt.Errorf("empty URL")
	}
	// Reject flag injection: URLs starting with "-" could be parsed as git flags.
	if u[0] == '-' {
		return fmt.Errorf("URL must not start with '-': %q", u)
	}
	// Reject control characters (newlines, null bytes) that could break argument parsing.
	for _, c := range u {
		if c < 0x20 || c == 0x7f {
			return fmt.Errorf("URL contains control character 0x%02x", c)
		}
	}
	// Require a recognized scheme or SCP-style SSH syntax (git@host:path).
	// Allowed schemes: https, http, git, ssh.
	// SCP syntax: contains "@" and ":" but no "://" (e.g., git@github.com:org/repo.git).
	allowedSchemes := []string{"https://", "http://", "git://", "ssh://"}
	for _, scheme := range allowedSchemes {
		if strings.HasPrefix(u, scheme) {
			return nil
		}
	}
	// SCP-style: user@host:path
	if strings.Contains(u, "@") && strings.Contains(u, ":") && !strings.Contains(u, "://") {
		return nil
	}
	return fmt.Errorf("unrecognized URL scheme (allowed: https, http, git, ssh, or SCP-style): %q", u)
}

// gitLogFormat is the format string for git log output.
// Fields are separated by the record separator character (0x1e).
// Each commit is terminated by the group separator (0x1d).
const (
	fieldSep  = "\x1e"
	commitSep = "\x1d"
	// Format: hash, parent_hashes, author_name, author_email, author_date,
	//         committer_name, committer_email, committer_date, subject
	gitLogFormat = "%H" + fieldSep + "%P" + fieldSep +
		"%an" + fieldSep + "%ae" + fieldSep + "%aI" + fieldSep +
		"%cn" + fieldSep + "%ce" + fieldSep + "%cI" + fieldSep +
		"%s" + commitSep
)

// parseGitLog runs git log and inserts commits into the database.
func (f *FacadeCollector) parseGitLog(ctx context.Context, repoID int64, clonePath string, result *FacadeResult) error {
	f.logger.Info("parsing git log", "repo_id", repoID, "path", clonePath)

	// Determine the default branch (what HEAD points to in the bare clone).
	// Only count commits on the default branch (main/master/dev/etc.) to match
	// the GitHub/GitLab API commit count. Augur does the same — --all would
	// include unmerged feature branches and inflate the count.
	defaultBranch := resolveDefaultBranch(ctx, clonePath)
	f.logger.Info("using default branch for git log", "repo_id", repoID, "branch", defaultBranch)

	// v0.29.58 (2026-09-22 log review, finding 2): an EMPTY repository —
	// a bare clone whose default branch has no commits — is a complete
	// facade pass with zero commits, not a failure. Before this probe,
	// git log exited 128 on the unborn ref and 585 such repositories in
	// one eight-hour run each logged a WARN with no diagnostic. The probe
	// is a yes/no with an error arm (SR-16): only a definitive "the ref
	// resolves to no commit" (exit 1 under --quiet) takes the empty path;
	// any other failure (not a repository, a corrupt object store) falls
	// through to git log, whose stderr is now kept, so the real cause
	// reaches the log.
	if empty, perr := defaultBranchIsEmpty(ctx, clonePath, defaultBranch); perr == nil && empty {
		f.logger.Info("repository has no commits on its default branch — facade complete with zero commits",
			"repo_id", repoID, "branch", defaultBranch)
		result.EmptyDefaultBranch = true
		return nil
	}

	// Run git log with --numstat for per-file stats on the default branch only.
	// Derived context (v0.27.105 ultrareview, same class as the
	// whitespace walker's bug_001): a scanner error (token too long)
	// exits the read loop with git still writing; waiting on an undrained
	// pipe then blocks forever. Cancelling kills git's whole group first.
	logCtx, cancelLog := context.WithCancel(ctx)
	defer cancelLog()
	cmd := exec.CommandContext(logCtx, "git", "-C", clonePath, "log",
		defaultBranch,
		"--numstat",
		"--format="+gitLogFormat,
	)
	// Keep git's diagnostic (bounded) for the exit-error path below;
	// startSweptCommand owns stdout and the process group, not stderr.
	stderr := &stderrCapture{}
	cmd.Stderr = stderr

	// startSweptCommand (not cmd.StdoutPipe) so a child that inherits
	// git's stdout and outlives it cannot wedge this worker: the group is
	// swept when the leader exits, the write end closes, and the read loop
	// below reaches EOF. Same shape as scanSCC — see PR #207, where the
	// wedge was found in scc and this site shared it with even less
	// protection (no Setpgid, no Cancel, no WaitDelay).
	swept, err := startSweptCommand(cmd)
	if err != nil {
		return fmt.Errorf("starting git log: %w", err)
	}
	defer swept.Close()
	stdout := swept.Stdout

	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 1024*1024), 10*1024*1024)

	var (
		currentCommit *parsedCommit
		batch         []*parsedCommit
	)
	const batchSize = 500

	for scanner.Scan() {
		line := scanner.Text()

		// Check if this line contains a commit record separator.
		// Format: HASH\x1ePARENTS\x1e...\x1eSUBJECT\x1d  (separator at END of header)
		if strings.Contains(line, commitSep) {
			parts := strings.SplitN(line, commitSep, 2)

			// Flush previous commit before starting a new one.
			if currentCommit != nil {
				batch = append(batch, currentCommit)
				if len(batch) >= batchSize {
					if err := f.insertCommitBatch(ctx, repoID, batch, result); err != nil {
						if errors.Is(err, context.Canceled) {
							// Shutdown mid-stream: kill git so Wait cannot
							// deadlock on the undrained pipe, then surface
							// the cancel (pass 37).
							cancelLog()
							_ = swept.Wait()
							return err
						}
						result.Errors = append(result.Errors, err)
					}
					batch = batch[:0]
				}
			}

			// The commit header is BEFORE the separator (parts[0]).
			header := parts[0]
			if strings.Contains(header, fieldSep) {
				currentCommit = parseCommitHeader(header)
			} else {
				currentCommit = nil
			}

			// If there's content after the separator, it's the next commit header
			// (happens when two commits have no numstat lines between them).
			if len(parts) > 1 && parts[1] != "" && strings.Contains(parts[1], fieldSep) {
				// Flush the commit we just parsed (it has no files).
				if currentCommit != nil {
					batch = append(batch, currentCommit)
				}
				currentCommit = parseCommitHeader(parts[1])
			}
			continue
		}

		// Check if this is a commit header line (first line of output or after blank).
		if strings.Contains(line, fieldSep) && strings.Count(line, fieldSep) >= 7 {
			if currentCommit != nil {
				batch = append(batch, currentCommit)
				if len(batch) >= batchSize {
					if err := f.insertCommitBatch(ctx, repoID, batch, result); err != nil {
						if errors.Is(err, context.Canceled) {
							// Shutdown mid-stream: kill git so Wait cannot
							// deadlock on the undrained pipe, then surface
							// the cancel (pass 37).
							cancelLog()
							_ = swept.Wait()
							return err
						}
						result.Errors = append(result.Errors, err)
					}
					batch = batch[:0]
				}
			}
			currentCommit = parseCommitHeader(line)
			continue
		}

		// Numstat line (or blank line).
		if currentCommit != nil && line != "" {
			parseNumstatLine(currentCommit, line)
		}
	}

	// Flush last commit + remaining batch.
	if currentCommit != nil {
		batch = append(batch, currentCommit)
	}
	if len(batch) > 0 {
		if err := f.insertCommitBatch(ctx, repoID, batch, result); err != nil {
			if errors.Is(err, context.Canceled) {
				_ = swept.Wait()
				return err
			}
			result.Errors = append(result.Errors, err)
		}
	}
	// Every commit the walk read is stored now (or its write failed and
	// was reported), so the edges that crossed a batch can find both ends.
	// Before the scanner and exit checks on purpose: the commits of a walk
	// that ended early are stored, and so are their edges.
	f.insertDeferredParents(ctx, repoID, result)

	if scanErr := scanner.Err(); scanErr != nil {
		// Early scanner exit — kill git so Wait() below can return
		// instead of deadlocking on the undrained pipe.
		cancelLog()
		_ = swept.Wait()
		return fmt.Errorf("scanning git log: %w", scanErr)
	}

	if err := swept.Wait(); err != nil {
		// The captured stderr rides on the exit error; execErr still
		// replaces it with ctx.Err() on a shutdown, so a kill is never
		// reported as a git failure.
		err = withStderr(err, stderr.String())
		return fmt.Errorf("git log exited with error: %w", execErr(ctx, err))
	}

	return nil
}

// insertDeferredParents writes the parent edges insertCommitBatch set
// aside because the parent was not in the child's batch, and empties the
// list. An edge whose parent is not on the walked branch at all (a shallow
// boundary) still writes nothing, as before. A shutdown stops it with one
// line; the next walk writes what is left.
func (f *FacadeCollector) insertDeferredParents(ctx context.Context, repoID int64, result *FacadeResult) {
	edges := result.deferredParents
	result.deferredParents = nil
	failed := 0
	var firstErr error
	for i, e := range edges {
		if ctx.Err() != nil {
			f.logger.Info("commit parents interrupted by shutdown — skipping remaining edges",
				"repo_id", repoID, "remaining", len(edges)-i, "cause", ctx.Err())
			return
		}
		if err := f.store.InsertCommitParent(ctx, repoID, e.child, e.parent); err != nil {
			if errors.Is(err, context.Canceled) {
				continue // the guard above reports it once
			}
			failed++
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	if failed > 0 {
		f.logger.Warn("failed to insert commit parents after the walk",
			"repo_id", repoID, "failed", failed, "edges", len(edges), "first_error", firstErr)
	}
}

// defaultBranchIsEmpty reports whether ref resolves to no commit in the
// bare clone (an empty repository, or a default branch that was never
// pushed). It is the yes/no probe parseGitLog runs before git log.
//
// `git rev-parse --verify --quiet <ref>^{commit}` exits 0 when the ref
// names a commit and 1 when it does not; every other failure (128: not a
// repository, corrupt refs) is an ERROR, not an answer, and is returned
// so the caller does not mistake a broken clone for an empty one (SR-16).
func defaultBranchIsEmpty(ctx context.Context, clonePath, ref string) (bool, error) {
	cmd := exec.CommandContext(ctx, "git", "-C", clonePath, "rev-parse", "--verify", "--quiet", ref+"^{commit}")
	_, err := cmd.Output()
	if err == nil {
		return false, nil
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) && ee.ExitCode() == 1 && ctx.Err() == nil {
		return true, nil
	}
	return false, withStderr(execErr(ctx, err), exitStderr(err))
}

// commitParentEdge is one parent link of the walk, by hash.
type commitParentEdge struct{ child, parent string }

type parsedCommit struct {
	Hash           string
	Parents        []string
	AuthorName     string
	AuthorEmail    string
	AuthorDate     string
	CommitterName  string
	CommitterEmail string
	CommitterDate  string
	Subject        string
	Files          []parsedFile
}

type parsedFile struct {
	Additions int
	Deletions int
	Filename  string
}

func parseCommitHeader(line string) *parsedCommit {
	// Remove any trailing commit separator.
	line = strings.TrimSuffix(line, commitSep)
	line = strings.TrimSpace(line)

	fields := strings.SplitN(line, fieldSep, 9)
	if len(fields) < 9 {
		return nil
	}
	var parents []string
	if fields[1] != "" {
		parents = strings.Fields(fields[1])
	}
	return &parsedCommit{
		Hash:           fields[0],
		Parents:        parents,
		AuthorName:     fields[2],
		AuthorEmail:    fields[3],
		AuthorDate:     fields[4],
		CommitterName:  fields[5],
		CommitterEmail: fields[6],
		CommitterDate:  fields[7],
		Subject:        fields[8],
	}
}

func parseNumstatLine(c *parsedCommit, line string) {
	parts := strings.SplitN(line, "\t", 3)
	if len(parts) != 3 {
		return
	}
	adds, _ := strconv.Atoi(parts[0])
	dels, _ := strconv.Atoi(parts[1])
	c.Files = append(c.Files, parsedFile{
		Additions: adds,
		Deletions: dels,
		Filename:  parts[2],
	})
}

// insertCommitBatch inserts a batch of parsed commits into the database.
//
// result.Commits is incremented ONCE per parsedCommit (not once per
// inserted row), so it reflects the distinct commit count rather than
// the row count. The commits table stores one row per file per commit,
// so a naive per-row increment inflated by the average files-per-commit
// — that bug was the source of the v0.19.11 dashboard mis-display.
// See `summary/04-refactoring-plan.md` for the diagnosis.
func (f *FacadeCollector) insertCommitBatch(ctx context.Context, repoID int64, batch []*parsedCommit, result *FacadeResult) error {
	unparseableTimestamps := 0
	defer func() {
		if unparseableTimestamps > 0 {
			f.logger.Warn("commits with unparseable author dates — NULL timestamps exclude them from every time-bucketed series",
				"repo_id", repoID, "count", unparseableTimestamps)
		}
	}()
	// Phase 1 — build every row for the batch (v0.27.97, summary/21 F2:
	// the per-row UpsertCommit loop cost 296.8 h / 293.5M single-row
	// round trips in the 2026-08-18 production snapshot; the batch write
	// collapses them ~500×).
	rows := make([]*model.Commit, 0, len(batch)*4)
	msgs := make([]*model.CommitMessage, 0, len(batch))
	built := make([]*parsedCommit, 0, len(batch))
	for i, pc := range batch {
		// v0.27.91: once the job's context is canceled, every remaining
		// write is guaranteed to fail with the same "context canceled"
		// error. Bail out of the BUILD with ONE aggregate line (v0.27.39
		// pattern) and persist nothing new — this function has always
		// swallowed per-row failures, so the return contract stays
		// unchanged and the data outcome is byte-identical (nothing can
		// be written post-cancel).
		if ctx.Err() != nil {
			f.logger.Info("commit batch interrupted by shutdown — skipping remaining commits",
				"repo_id", repoID, "remaining", len(batch)-i, "cause", ctx.Err())
			return nil
		}
		now := time.Now()
		// If there are no per-file entries, insert a single row for the commit.
		files := pc.Files
		if len(files) == 0 {
			files = []parsedFile{{Filename: "(no files)"}}
		}

		// Resolve affiliations from email domains.
		authorAff := f.affiliations.Resolve(ctx, pc.AuthorEmail)
		committerAff := f.affiliations.Resolve(ctx, pc.CommitterEmail)

		if parseTimestamp(pc.AuthorDate) == nil && pc.AuthorDate != "" {
			// v0.27.39 (summary/18 Phase 2): an unparseable author date
			// silently NULLs cmt_author_timestamp — the commit then
			// vanishes from every timestamp-bucketed series while still
			// counting in COUNT(DISTINCT hash) stats, so charts and
			// tiles disagree with no trace.
			unparseableTimestamps++
		}
		for _, file := range files {
			commit := &model.Commit{
				RepoID:               repoID,
				Hash:                 pc.Hash,
				AuthorName:           pc.AuthorName,
				AuthorRawEmail:       pc.AuthorEmail,
				AuthorEmail:          pc.AuthorEmail,
				AuthorDate:           extractDate(pc.AuthorDate),
				AuthorAffiliation:    authorAff,
				AuthorTimestamp:      parseTimestamp(pc.AuthorDate),
				CommitterName:        pc.CommitterName,
				CommitterRawEmail:    pc.CommitterEmail,
				CommitterEmail:       pc.CommitterEmail,
				CommitterDate:        extractDate(pc.CommitterDate),
				CommitterAffiliation: committerAff,
				CommitterTimestamp:   parseTimestamp(pc.CommitterDate),
				Filename:             file.Filename,
				LinesAdded:           file.Additions,
				LinesRemoved:         file.Deletions,
				Origin:               model.DataOrigin{ToolSource: "aveloxis-facade", DataSource: "git"},
			}
			commit.Origin.DataCollectionDate = now
			rows = append(rows, commit)
		}
		built = append(built, pc)
		if pc.Subject != "" {
			msgs = append(msgs, &model.CommitMessage{
				RepoID:  repoID,
				Hash:    pc.Hash,
				Message: pc.Subject,
			})
		}
	}

	// Phase 2 — persist commit-file rows in one batched write. On batch
	// failure, degrade to the pre-v0.27.97 per-row path so one poison row
	// can't lose the other 499 (collect what we can; the fallback keeps
	// the old per-row WARN + counting semantics exactly).
	inserted, err := f.store.UpsertCommitBatch(ctx, rows)
	result.NewCommitRows += inserted // chunks that committed before a failure count too
	if err != nil {
		if ctx.Err() != nil {
			// Shutdown mid-write: no fallback on the dead ctx, no WARN;
			// the rows are re-walked next cycle (pass 37).
			result.CommitWriteFailures += len(rows)
			return ctx.Err()
		}
		f.logger.Warn("commit batch write failed — falling back to per-row upserts",
			"repo_id", repoID, "rows", len(rows), "error", err)
		f.upsertCommitRowsFallback(ctx, repoID, rows, result)
	} else {
		// Batch success means every commit's rows are in place (inserted
		// or already present) — count each commit once, matching the
		// v0.19.11 distinct-commit contract.
		for _, pc := range built {
			result.Commits++
			result.noteCommitDaily(parseTimestamp(pc.AuthorDate), pc.AuthorEmail)
		}
		for _, r := range rows {
			result.noteCommitWritten(r.AuthorTimestamp)
		}
	}

	// Phase 3 — commit parents, per commit (deliberately outside F2's
	// batch scope: different INSERT..SELECT shape, 11.6 h measured).
	// InsertCommitParent joins BOTH hashes to the commits table and writes
	// nothing when either is absent. Running after the batch persist means
	// a same-batch parent's rows exist. git log lists a child before its
	// parent, so a parent outside this batch is usually in a LATER one and
	// not stored yet: before 0.29.236 that edge was skipped without an
	// error (about 2% of a history's edges on a first walk; the data test
	// of 2026-11-26). Such an edge is kept on the result and written by
	// parseGitLog after the last batch.
	inBatch := make(map[string]struct{}, len(built))
	for _, pc := range built {
		inBatch[pc.Hash] = struct{}{}
	}
	for i, pc := range built {
		// v0.27.98 (PR #181): this phase runs after the build loop's
		// cancel guard, so it needs its own — a cancellation here would
		// otherwise grind through every remaining parent with a WARN per
		// row (the v0.27.91 flood class).
		if ctx.Err() != nil {
			f.logger.Info("commit parents interrupted by shutdown — skipping remaining commits",
				"repo_id", repoID, "remaining", len(built)-i, "cause", ctx.Err())
			return nil
		}
		for _, parentHash := range pc.Parents {
			if _, ok := inBatch[parentHash]; !ok {
				result.deferredParents = append(result.deferredParents, commitParentEdge{
					// Cloned: both are slices of the walk's header line, which a
					// kept edge would otherwise hold in memory to the end.
					child: strings.Clone(pc.Hash), parent: strings.Clone(parentHash),
				})
				continue
			}
			if err := f.store.InsertCommitParent(ctx, repoID, pc.Hash, parentHash); err != nil {
				// Round-8 burn-down: a cancelled context is a `stop serve`, not a
				// defect. Only the log is suppressed — surrounding behaviour is
				// unchanged and the work is retried on the next cycle.
				if !errors.Is(err, context.Canceled) {
					f.logger.Warn("failed to insert commit parent",
						"hash", pc.Hash, "parent", parentHash, "error", err)
				}
			}
		}
	}

	// Phase 4 — commit messages, batched with the same fallback contract.
	if len(msgs) > 0 {
		if err := f.store.UpsertCommitMessageBatch(ctx, msgs); err != nil {
			if ctx.Err() != nil {
				return ctx.Err() // shutdown, not a failure (pass 37)
			}
			f.logger.Warn("commit message batch write failed — falling back to per-row upserts",
				"repo_id", repoID, "messages", len(msgs), "error", err)
			for _, msg := range msgs {
				if ctx.Err() != nil {
					break
				}
				if err := f.store.UpsertCommitMessage(ctx, msg); err != nil {
					// Round-8 burn-down: a cancelled context is a `stop serve`, not a
					// defect. Only the log is suppressed — surrounding behaviour is
					// unchanged and the work is retried on the next cycle.
					if !errors.Is(err, context.Canceled) {
						f.logger.Warn("failed to upsert commit message", "hash", msg.Hash, "error", err)
					}
				} else {
					result.CommitMessages++
				}
			}
		} else {
			result.CommitMessages += len(msgs)
		}
	}
	return nil
}

// upsertCommitRowsFallback is the pre-v0.27.97 per-row write path, kept
// verbatim as the degradation target when a batched INSERT fails: one
// poison row (or a transient mid-batch error) must not lose the whole
// batch. Counting matches the old semantics — a commit counts once when at
// least one of its file rows landed.
func (f *FacadeCollector) upsertCommitRowsFallback(ctx context.Context, repoID int64, rows []*model.Commit, result *FacadeResult) {
	insertedByHash := make(map[string]bool)
	for i, commit := range rows {
		if ctx.Err() != nil {
			f.logger.Info("commit fallback interrupted by shutdown — skipping remaining rows",
				"repo_id", repoID, "remaining", len(rows)-i, "cause", ctx.Err())
			result.CommitWriteFailures += len(rows) - i
			break
		}
		if err := f.store.UpsertCommit(ctx, commit); err != nil {
			// Round-8 burn-down: a cancelled context is a `stop serve`, not a
			// defect. Only the log is suppressed — surrounding behaviour is
			// unchanged and the work is retried on the next cycle.
			if !errors.Is(err, context.Canceled) {
				f.logger.Warn("failed to upsert commit", "hash", commit.Hash, "file", commit.Filename, "error", err)
			}
			result.CommitWriteFailures++
			continue
		}
		result.NewCommitRows++
		result.noteFallbackRowWritten(insertedByHash, commit)
	}
	result.Commits += len(insertedByHash)
}

// commitDayKey is one (UTC day, author email) bucket of the fold.
type commitDayKey struct {
	day   string // YYYY-MM-DD, UTC
	email string
}

// noteCommitDaily folds one commit proven written into its (UTC day, author)
// bucket. Called once per COMMIT (not per file row), beside the distinct
// commit count. The key is the scrubbed email — the string the commits rows
// carry — so the readers' joins match and two raw spellings that scrub
// alike share one bucket (review round 1 F3).
func (r *FacadeResult) noteCommitDaily(ts *time.Time, email string) {
	if ts == nil {
		return
	}
	if r.commitDaily == nil {
		r.commitDaily = make(map[commitDayKey]int)
	}
	r.commitDaily[commitDayKey{day: ts.UTC().Format("2006-01-02"), email: db.SafeUTF8(email)}]++
}

// noteFallbackRowWritten is the per-row fallback's bookkeeping for one FILE
// row proven written: the commit's bounds and daily bucket fold once, where
// its hash is first seen (review round 1 F1: folding every row counted a
// ten-file commit ten times).
func (r *FacadeResult) noteFallbackRowWritten(seen map[string]bool, commit *model.Commit) {
	if seen[commit.Hash] {
		return
	}
	seen[commit.Hash] = true
	r.noteCommitWritten(commit.AuthorTimestamp)
	r.noteCommitDaily(commit.AuthorTimestamp, commit.AuthorEmail)
}

// commitDailyRows is the fold as store rows, in a stable order; nil when the
// walk folded nothing (the store then clears the repository's rows).
func (r *FacadeResult) commitDailyRows() []db.CommitDailyRow {
	if len(r.commitDaily) == 0 {
		return nil
	}
	rows := make([]db.CommitDailyRow, 0, len(r.commitDaily))
	for k, n := range r.commitDaily {
		day, err := time.Parse("2006-01-02", k.day)
		if err != nil {
			continue // cannot happen: the key is formatted from a time
		}
		row := db.CommitDailyRow{Day: day, AuthorEmail: k.email, Commits: n}
		// A GitHub noreply address names the author's LOGIN, which the
		// reader maps to the contributor row through the backfill's own
		// rule (LOWER(gh_login)) — so the daily arm counts web-UI and
		// squash-merge commits, which get no alias row (review round 1
		// F2). Never an id: the deterministic PlatformUUID is the id the
		// resolver WANTS, not the one it keeps when a legacy row already
		// holds the login (review round 2 F1; SR-6).
		if info := ParseNoreplyEmail(k.email); info != nil {
			row.AuthorLogin = info.Login
			row.AuthorGhUserID = info.UserID // GitHub's stable id (0 for the ID-less form): a login can be renamed, this cannot (round 3 F2)
		}
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		if !rows[i].Day.Equal(rows[j].Day) {
			return rows[i].Day.Before(rows[j].Day)
		}
		return rows[i].AuthorEmail < rows[j].AuthorEmail
	})
	return rows
}

// recordCommitDaily records this run's fold as the repository's daily
// commit rows (summary/49). Called only after a COMPLETED walk: a partial
// one leaves the previous rows, which are still a whole earlier walk. The
// rows the walk did not see are trimmed only when every walked commit was
// proven written (review round 2 F2): a walk that swallowed writes still
// records what it saw, so the picture stays fresh, but a sparser picture
// never replaces a fuller one — and the WARN says the rows were not
// trimmed. Only a trimming replace stamps the repository's picture complete
// (repos.commit_daily_complete_at): the readers take the commits table
// until then, so a swallowed-writes walk on a never-filled repository never
// puts a sparse picture in front of the fuller table (PR #226 review
// 5448678338). A failure is logged and never fails the facade: the readers
// take the commits table while the repository is unstamped, and keep the
// previous rows otherwise.
//
// It reports whether the fold is COMPLETE: recorded and trimmed, so every
// commit the walk wrote is in it. An untrimmed record (swallowed writes)
// is not: a chunk can commit new rows before its batch fails, and those
// rows are folded only if the per-row fallback then writes them (L10 round
// 1 on 0.29.79), so the caller clears the stamp for it too.
func (f *FacadeCollector) recordCommitDaily(ctx context.Context, repoID int64, result *FacadeResult) bool {
	if ctx.Err() != nil || f.store == nil { // a stop; or a facade built without a store (unit tests)
		return false
	}
	trim := result.CommitWriteFailures == 0
	if !trim {
		f.logger.Warn("daily commit counts recorded without trimming — this walk swallowed commit writes, so rows it may have missed are kept until a clean walk",
			"repo_id", repoID, "commit_write_failures", result.CommitWriteFailures)
	}
	replace := f.store.ReplaceRepoCommitDaily
	if f.replaceCommitDaily != nil {
		replace = f.replaceCommitDaily
	}
	if err := replace(ctx, repoID, result.commitDailyRows(), trim); err != nil {
		if errors.Is(err, context.Canceled) {
			return false // a stop, not a failure to log
		}
		f.logger.Warn("could not replace the repository's daily commit counts — its page keeps the previous rows (or reads the commits table if they were never complete, or if this walk added commits) until the next collection",
			"repo_id", repoID, "error", err)
		return false
	}
	return trim
}

// commitDailyInvalidateTimeout bounds the stamp clear, which runs on a
// context detached from a stop (the walk's new rows are committed whether
// or not serve is stopping): one primary-key UPDATE behind at most one
// other writer's per-repository lock. The same bound as `aveloxis
// collect`'s cache stamp on its way out.
const commitDailyInvalidateTimeout = 10 * time.Second

// invalidateUnrecordedDaily clears the completeness stamp of a repository
// whose walk inserted new commit rows and did not record its daily fold
// completely (the replace failed or was stopped, or it could not trim).
// Declined alternative (Copilot's first option): clearing BEFORE the
// writes, or in the same statement as each insert, would also cover a
// process killed between the writes and the record — but it would send
// every large repository that gained commits to the commits-table path for
// its whole walk (hours on a kernel fork; the 120 s timeouts this table
// ended). A killed process is healed by its next clean walk.
func (f *FacadeCollector) invalidateUnrecordedDaily(ctx context.Context, repoID int64, result *FacadeResult) {
	if f.store == nil {
		return
	}
	// Detached from the stop on purpose: the walk's new rows are committed
	// whether or not serve is stopping, so the clear must still run. A stop
	// cannot cancel this context (only its bound can end it), so its
	// failure is never a shutdown and is logged as a failure (the shutdown
	// ratchet's rule covers stop-bound contexts).
	detached, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitDailyInvalidateTimeout)
	defer cancel()
	if err := f.store.InvalidateCommitDailyComplete(detached, repoID); err != nil {
		f.logger.Error("could not clear the daily commit counts' completeness stamp after new commits were not recorded completely — the repository page may omit those commits until the next clean walk (or heal-commit-daily)",
			"repo_id", repoID, "new_commit_rows", result.NewCommitRows, "error", err)
		return
	}
	f.logger.Info("daily commit counts marked incomplete — this walk added commits and did not record them completely (a failed, stopped or untrimmed replace); the page reads the commits table until the next clean walk",
		"repo_id", repoID, "new_commit_rows", result.NewCommitRows)
}

// noteCommitWritten widens the run's commit bounds by one row proven written
// (a NULL author timestamp bounds nothing, and neither does a bogus one —
// 2026-10-07, NVIDIA/nova's 2080s, or the epoch an unset clock stamps: the
// row is kept, the bound is not; db.LatestPlausibleCommitTime and
// db.EarliestPlausibleCommitTime).
func (r *FacadeResult) noteCommitWritten(ts *time.Time) {
	if ts == nil || !ts.Before(db.LatestPlausibleCommitTime(time.Now())) || ts.Before(db.EarliestPlausibleCommitTime()) {
		return
	}
	if r.FirstCommitAt.IsZero() || ts.Before(r.FirstCommitAt) {
		r.FirstCommitAt = *ts
	}
	if ts.After(r.LastCommitAt) {
		r.LastCommitAt = *ts
	}
}

// recordCommitBounds folds the run's commit bounds into the repository row
// (O11 option 2; the store fills an unfilled row from the table). A failure
// is logged and never fails the facade: an unfilled column is read live, and
// a filled one keeps its previous value until the next collection.
func (f *FacadeCollector) recordCommitBounds(ctx context.Context, repoID int64, result *FacadeResult) {
	if ctx.Err() != nil || f.store == nil { // a stop; or a facade built without a store (unit tests)
		return
	}
	if err := f.store.RecordCommitBounds(ctx, repoID, result.FirstCommitAt, result.LastCommitAt); err != nil {
		if errors.Is(err, context.Canceled) {
			return // a stop, not a failure
		}
		f.logger.Warn("could not record the repository's commit bounds — unfilled bounds are read live; filled ones keep their previous value until the next collection",
			"repo_id", repoID, "error", err)
	}
}

// extractDate returns the YYYY-MM-DD portion of an ISO 8601 date string.
func extractDate(isoDate string) string {
	if len(isoDate) >= 10 {
		return isoDate[:10]
	}
	return isoDate
}

func parseTimestamp(isoDate string) *time.Time {
	t, err := time.Parse(time.RFC3339, isoDate)
	if err != nil {
		return nil
	}
	return &t
}

// resolveDefaultBranch returns the default branch name for a bare clone.
// In a bare repo, HEAD is a symbolic ref pointing to the default branch
// (e.g., "ref: refs/heads/main"). Falls back to "HEAD" if detection fails,
// which makes git log use whatever HEAD resolves to.
func resolveDefaultBranch(ctx context.Context, clonePath string) string {
	cmd := exec.CommandContext(ctx, "git", "-C", clonePath, "symbolic-ref", "HEAD")
	out, err := cmd.Output()
	if err != nil {
		return "HEAD" // fallback — git log HEAD works on bare clones
	}
	// Output is like "refs/heads/main\n" — extract the branch name.
	ref := strings.TrimSpace(string(out))
	// Return the full ref so git log can use it directly.
	return ref
}

// BareClonePath is where a repo's bare clone lives under a clone
// directory. One spelling for the facade (which creates it), analysis
// (which needs it) and the scheduler (which skips phases without it).
func BareClonePath(cloneDir string, repoID int64) string {
	return filepath.Join(cloneDir, fmt.Sprintf("repo_%d", repoID))
}

// HasBareClone reports whether a repo's bare clone exists. A repository
// that could not be fetched at all (DMCA takedown, disabled by GitHub,
// deleted) has none, and every phase that reads the clone — analysis,
// scorecard's local mode — can only fail (v0.29.56: 8 repos in two hours
// of the 2026-09-17 log logged "analysis failed: no bare clone" and then
// spent a remote scorecard run each to be told the repository is
// unreachable).
func HasBareClone(cloneDir string, repoID int64) bool {
	_, err := os.Stat(filepath.Join(BareClonePath(cloneDir, repoID), "HEAD"))
	if err == nil {
		return true
	}
	// Only a genuine "not there" means there is no clone. A stat that fails
	// for any other reason (an unreadable or unmounted clone directory) says
	// nothing, and reading it as "no clone" would assert a takedown or
	// deletion that did not happen — and silently skip analysis and
	// scorecard fleet-wide (SR-16: a probe needs an error arm).
	return !errors.Is(err, fs.ErrNotExist)
}
