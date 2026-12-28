// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package collector — commit_resolver.go resolves git commit authors to
// GitHub/GitLab users, populating cmt_author_platform_username and enriching
// the contributors table with full platform profile data.
//
// This is the Go implementation of augur-contributor-resolver scripts 2 and 3.
// It runs as a post-facade phase, after commits are inserted from git log.
//
// Resolution strategy (in priority order, cheapest first):
//  1. Noreply email parse — zero API calls, extracts login+user_id from
//     GitHub noreply addresses like 12345+user@users.noreply.github.com
//  2. Contributor DB lookup — check if we already know this email
//  3. GitHub Commits API — GET /repos/{owner}/{repo}/commits/{sha} returns
//     the GitHub account linked to the AUTHOR's address, when there is one.
//     The committer's account is never taken (0.30.5): it is the account
//     that applied the commit, not the person who wrote it.
//  4. GitHub Search API — search/users?q=email, then the commit search by
//     author address (for non-noreply emails)
//
// Strategies 3 and 4 are not run for an address GitHub answered "no
// account" for within the hold (0.30.5; see unresolvedRun): the record of
// unresolved addresses carries the time of that answer.
//
// The resolver also:
//   - Backfills all gh_* columns on the contributor row
//   - Handles login renames (same gh_user_id, different login)
//   - Creates contributor aliases for commit emails
//   - Uses deterministic GithubUUID for contributor IDs (Augur-compatible)
package collector

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/github"
)

// CommitResolver resolves commit authors to platform users.
type CommitResolver struct {
	store *db.PostgresStore
	http  *platform.HTTPClient
	// searchClient is the shared email→identity API surface (Search API +
	// global commit-search). An interface so tests can fake it; in
	// production it's a *github.Client built from the same key pool.
	searchClient emailSearchClient
	logger       *slog.Logger
	// recordUnresolved records an address no strategy resolved, with
	// GitHub's "no account" stamp when tried (store.RecordUnresolvedEmail),
	// and loadUnresolved reads the record for a run's addresses
	// (store.LoadUnresolvedEmailState). Fields so a test can count the calls
	// and make them fail.
	recordUnresolved func(ctx context.Context, addr string, tried bool) error
	loadUnresolved   func(ctx context.Context, addrs []string) (present, fresh map[string]bool, err error)
	// unresolved is the current run's view of the record of unresolved
	// addresses (ResolveCommits loads it; nil before the first run).
	unresolved *unresolvedRun

	// Caches to avoid repeated lookups within a run: the author each email
	// and each commit hash resolved to (the zero commitAuthor for not
	// found). They carry the contributor ROW once one is known, not only the
	// login (review 17, R17-3): a login is not an identity, and a cache that
	// answered with a login alone handed the commit to whichever row the
	// login named later.
	emailCache map[string]commitAuthor
	hashCache  map[string]commitAuthor
	// The contributor merge epoch the two caches were last checked under
	// (syncCaches; review 25, H2).
	epochGuard db.MergeEpochGuard
	// transient records emails whose API SEARCH (Strategy 4) failed WITHOUT
	// an answer this run (worklist item 16, review round 1): not a miss —
	// nothing is cached or stamped — but the next commits by the same author
	// skip the search instead of re-spending the budget and logging a WARN
	// each. Decided as a class (review round 2): the memo covers exactly
	// what failed, the search; the per-commit SHA lookup (Strategy 3) still
	// runs, since it can answer for a commit the email search never could.
	// Never persisted; the next run retries.
	transient map[string]bool
	// profileCopied: the contributor rows whose mirror profile this run has
	// already asked the store to copy from the account's identity row
	// (FillGitHubMirrorProfile on a database hit, UpsertContributorFull for
	// a row it wrote), so that a row is asked once per run however many of
	// its commits and addresses the caches replay (0.29.331). Never
	// persisted: a later run asks again only for a row it meets on another
	// unresolved commit (GetUnresolvedCommits reads only unstamped commits).
	profileCopied map[string]bool

	// bareClone is the repository's bare clone (the facade's, whose HEAD is
	// the default branch it walks); defaultBranch is that branch's commit
	// set, listed at most once per run and only after the first 422 — see
	// loadDefaultBranch. nil until listed; listed says an attempt was made.
	bareClone     string
	defaultBranch map[string]bool
	listed        bool
}

// WithBareClone gives the resolver the repository's bare clone, so a run
// that meets commits no longer on the default branch (history rewritten
// upstream) can recognise them locally instead of spending a SHA lookup on
// each and aborting on the 422s (worklist 73). Without it the resolver
// behaves as before.
func (r *CommitResolver) WithBareClone(path string) *CommitResolver {
	r.bareClone = path
	return r
}

// loadDefaultBranch lists the bare clone's default-branch commits once per
// run (`git rev-list HEAD`; the facade walks the same branch) and reports
// whether a list is available. Called only after a 422, so a repository
// whose commits all resolve never pays for the listing. A failure is
// logged and leaves the old behaviour (the 50-in-a-row abort) in place.
func (r *CommitResolver) loadDefaultBranch(ctx context.Context, repoID int64, unresolved []unresolvedCommit) bool {
	if r.listed {
		return r.defaultBranch != nil
	}
	r.listed = true
	if r.bareClone == "" {
		return false
	}
	// Streamed, and only this run's unresolved hashes are kept: the run
	// asks about nothing else, and holding the whole listing plus a map of
	// every branch commit cost 100+ MB on a kernel-size repository (PR #218
	// review A9).
	want := make(map[string]struct{}, len(unresolved))
	for _, c := range unresolved {
		want[c.Hash] = struct{}{}
	}
	cmd := exec.CommandContext(ctx, "git", "-C", r.bareClone, "rev-list", "HEAD")
	stderr := &stderrCapture{}
	cmd.Stderr = stderr
	set := make(map[string]bool)
	err := func() error {
		// startSweptCommand, not cmd.StdoutPipe: it owns the process group
		// and the pipe, so a child that outlives git cannot wedge the read
		// (PR #207).
		swept, err := startSweptCommand(cmd)
		if err != nil {
			return err
		}
		defer swept.Close()
		sc := bufio.NewScanner(swept.Stdout)
		for sc.Scan() {
			if h := strings.TrimSpace(sc.Text()); h != "" {
				if _, ok := want[h]; ok {
					set[h] = true
				}
			}
		}
		scanErr := sc.Err()
		if scanErr != nil {
			// Drain so git is not blocked on a full pipe before Wait.
			_, _ = io.Copy(io.Discard, swept.Stdout)
		}
		if waitErr := swept.Wait(); waitErr != nil {
			return waitErr
		}
		return scanErr
	}()
	if err != nil && ctx.Err() != nil {
		return false // a stop, not a failed listing: the loop's ctx check ends the run
	}
	if err != nil {
		r.logger.Warn("commit resolution: listing the default branch failed — commits not on it cannot be told apart this run",
			"repo_id", repoID, "clone", r.bareClone, "error", execErr(ctx, err), "stderr", stderr.String())
		return false
	}
	r.defaultBranch = set
	return true
}

// errTransientMemo is resolveOne's answer for a commit whose email is in
// transient once the SHA lookup has missed: the loop counts it
// (TransientSkipped) and moves on, without a WARN, without Errors++ and
// without recording the email as unresolved.
var errTransientMemo = errors.New("search for this email already failed without an answer this run")

// errNotOnDefaultBranch is resolveOne's answer for a commit that needs an API
// lookup but is not on the listed default branch (worklist 73): the loop
// counts it (NotOnDefaultBranch) and moves on, with no WARN and no 422 count.
var errNotOnDefaultBranch = errors.New("commit is not on the default branch")

// NewCommitResolver creates a resolver using the GitHub API via the given key pool.
// NewCommitResolver builds a resolver against the GitHub API at baseURL, or
// public GitHub when baseURL is empty. The base is a parameter for the same
// reason the breadth worker takes one (v0.29.57): these are the deployment's
// keys, and a hardcoded api.github.com sends an Enterprise token to a third
// party. BOTH clients here are built on it — the REST client and the search
// client — because either one carries the key.
func NewCommitResolver(store *db.PostgresStore, keys *platform.KeyPool, baseURL string, logger *slog.Logger) *CommitResolver {
	baseURL = platform.GitHubAPIBaseOrPublic(baseURL)
	return &CommitResolver{
		store:            store,
		http:             platform.NewHTTPClient(baseURL, keys, logger, platform.AuthGitHub),
		searchClient:     github.New(baseURL, keys, logger),
		logger:           logger,
		recordUnresolved: store.RecordUnresolvedEmail,
		loadUnresolved:   store.LoadUnresolvedEmailState,
		emailCache:       make(map[string]commitAuthor),
		hashCache:        make(map[string]commitAuthor),
		transient:        make(map[string]bool),
	}
}

// commitAuthor is what a strategy found for a commit's author: the GitHub
// login, the GitHub user number when the strategy had one, and the
// contributor row when one is known (the row the address names, or the row
// the account's upsert wrote). A login alone ("" row, 0 number) is the
// weakest answer: the commit is then attributed by its login, and only
// when one live row carries it.
type commitAuthor struct {
	login   string
	userID  int64
	cntrbID string
	// refused: the account's upsert was refused for this run (its identity
	// row is on a soft-deleted row, or the account is on two live rows;
	// review 18, M2 and L4). The author's later commits are counted the
	// same way and nothing is written for them: no alias, no attribution
	// (review 22, F8: they hit the cache and went to the alias step).
	refused error
	// miss says, for an author that was NOT found (login ""), how the run
	// came to that answer: see missKind. It travels with the cached answer,
	// so a commit answered from the run's caches is counted as the commit
	// that was asked about was.
	miss missKind
}

// missKind is why a commit's author was not found, as far as the record of
// unresolved addresses cares.
type missKind int

const (
	// missPlain: not found, and nothing GitHub said proves that the
	// address has no account: an automation or junk address (never asked
	// about), a commit GitHub does not have (404), an answer that was
	// not the commit asked about. The address is recorded as seen and is
	// asked about again at the next collection.
	missPlain missKind = iota
	// missForgeSaidNo: in this call GitHub's commit lookup answered "no
	// account is linked to the author" for a commit of the address AND the
	// e-mail searches ended with an answer about the address (no match
	// from the user search and from the commit search, or the 422 that
	// says the address cannot be searched). Only this is stamped.
	missForgeSaidNo
	// missHeld: the address holds a fresh stamp, so GitHub was not asked
	// at all. The stamp is left as it is: a skip that moved it would keep
	// the address held for ever.
	missHeld
)

// unresolvedRun is one run's view of the record of unresolved commit-author
// addresses (aveloxis_data.unresolved_commit_emails). Its three sets are
// keyed by model.EmailKey, the in-memory key of "the same address": the
// store answers for each spelling the run asked about, compared in the
// database, and the run keys the answers. (emailCache, the run's cache of
// who an address resolved to, stays keyed by the exact spelling on purpose:
// the store's crediting lookup compares exactly, and a folded cache over an
// exact lookup would make a commit's credit depend on which spelling the
// run met first.)
type unresolvedRun struct {
	// present: the address had a row when the run loaded the record.
	// fresh: GitHub answered "no account" for it within the hold, or this
	// run has just stored that answer. recorded: this run has made its one
	// write for the address, or tried to (after which present is not read
	// again for it).
	present, fresh, recorded map[string]bool
	// firstErr is the first failed write of the run, for its one WARN.
	firstErr error
}

// LogUnresolvedAddressHold logs, once at scheduler start, the effective hold
// on an unresolved commit-author address: how long after GitHub answered
// "no account" for it the commit resolver does not ask again. It is logged
// from the value the store's load compares stamps with
// (db.SearchResolveCooldown; there is no configured value).
func LogUnresolvedAddressHold(logger *slog.Logger) {
	logger.Info("commit resolver: unresolved-address hold", "hold", db.SearchResolveCooldown)
}

// unresolvedCommit is a commit needing author resolution (local mirror of db.UnresolvedCommit).
type unresolvedCommit struct {
	Hash  string
	Email string
}

// ResolveResult tracks resolver statistics.
type ResolveResult struct {
	TotalCommits         int
	ResolvedNoreply      int
	ResolvedDBHit        int
	ResolvedAPI          int
	ResolvedSearch       int
	ResolvedCommitSearch int // resolved via global commit-search (shared resolver)
	Unresolved           int
	// UnresolvedCached: the unresolved commits whose address held a fresh
	// "no account" stamp, so GitHub was not asked about them (0.30.5).
	// A PART of Unresolved, not a count beside it: accounted() counts each
	// such commit once, under Unresolved.
	UnresolvedCached int
	// AddressesStamped: the addresses this run stored GitHub's "no
	// account" answer for (the commit lookup said no account is linked to
	// the author, and the searches found no one or GitHub answered that the
	// address cannot be searched).
	AddressesStamped int
	// UnresolvedRecordFailed: the addresses whose write to the record of
	// unresolved addresses failed. Each is asked about again next run.
	UnresolvedRecordFailed int
	// What the commit lookups that found no author answered, one count per
	// lookup made: 200 with no account linked to the author; 404, the
	// commit is not on the forge; 200 with a body that is not the commit
	// asked about (it proves nothing, and is never stamped).
	LookupNoLink       int
	LookupNotFound     int
	LookupNotTheCommit int
	KeyExhausted       int // commits that failed because no API keys were available
	TransientSkipped   int // commits skipped because an earlier commit's search for the same email failed without an answer this run
	WriteFailed        int // commits resolved by a strategy whose write then failed (counted in Errors, not as resolved)
	// AliasesNoSingleRow: commits resolved to a login alone whose login
	// names no one live row, so no alias was made for their address
	// (FindContributorIDByLogin answered none; review 17, R17-2: the skip
	// was silent).
	AliasesNoSingleRow int
	// AccountsOnDeletedRows: commits whose account's identity row is on a
	// soft-deleted row with no row at its derived id; AccountsOnTwoLiveRows:
	// commits whose account turned out to be on two live rows. Neither is
	// attributed, aliased or counted as an error (review 18, M2 and L4).
	AccountsOnDeletedRows int
	AccountsOnTwoLiveRows int
	// CachedRowsMergedAway: cache entries dropped because a merge
	// soft-deleted the contributor they named since they were cached
	// (syncCaches; review 25, H2).
	CachedRowsMergedAway int
	// ProfileCopyChecks: the database hits whose row this run asked the
	// store to copy the account's profile onto (FillGitHubMirrorProfile, at
	// most one statement per contributor row per run; 0.29.331). It counts
	// statements sent, not rows filled: a statement that found the mirror
	// already full, found no identity row of the mirror's number, met a
	// soft-deleted row or failed wrote nothing, and is counted.
	ProfileCopyChecks int
	// AliasesOnMergedRows: alias writes not made because the row was
	// soft-deleted by a merge meanwhile (review 28, F6).
	AliasesOnMergedRows int
	// CanonicalsOnMergedRows: canonical-address writes not made because the
	// row was soft-deleted (review 34, R34-5).
	CanonicalsOnMergedRows int
	// Backfill is what the run's login backfill (BackfillCommitAuthorIDs)
	// attributed and what it left because the login names no one live row.
	Backfill           db.CommitAuthorBackfill
	Consecutive422     int // consecutive 422 "No commit found" errors from GitHub API
	NotOnDefaultBranch int // unresolved commits no longer on the default branch (history rewritten upstream): skipped, rows kept
	ContribsCreated    int
	ContribsUpdated    int
	AliasesCreated     int
	Errors             int
	// SearchAttempts and SearchTime are the email searches (the API tail)
	// this run made and the wall time spent in them, rate-limit waits
	// included (worklist item 76).
	SearchAttempts int
	SearchTime     time.Duration
}

// resolved is every commit a strategy resolved AND whose write landed: a
// commit whose author was found but whose SetCommitAuthorLogin or
// contributor upsert failed is an error, not a resolution (WriteFailed;
// batch-3 review round 3 — counting it under both sent accounted() past
// the commits visited and KeyExhausted negative).
func (r *ResolveResult) resolved() int {
	return r.ResolvedNoreply + r.ResolvedDBHit + r.ResolvedAPI + r.ResolvedSearch + r.ResolvedCommitSearch - r.WriteFailed
}

// accounted is every commit the run has an outcome for: resolved,
// unresolved, errored, or skipped on a memoised search failure — each
// commit once. UnresolvedCached is not a term: those commits are in
// Unresolved already, and adding them would count them twice and send
// KeyExhausted negative at a refusal. The two "remaining" formulas (key exhaustion, the 422 abort)
// subtract it from TotalCommits — one spelling (SR-17; batch-3 review round
// 2: both omitted TransientSkipped and ResolvedCommitSearch, so a key
// refusal after a memoised author counted the skipped commits as
// key-exhausted and flipped the run to FAILED).
func (r *ResolveResult) accounted() int {
	return r.resolved() + r.Unresolved + r.Errors + r.TransientSkipped + r.NotOnDefaultBranch
}

// IsSuccess returns true if the resolution completed meaningfully —
// i.e., most commits were resolved or legitimately unresolvable, not
// failed due to key exhaustion. It reads KeyExhausted alone; Errors and
// TransientSkipped reach it only through accounted() at a refusal.
//
// v0.20.10 (Fix F) fixes an integer-division bug in the original
// formulation `r.KeyExhausted < r.TotalCommits/2`. With TotalCommits=1,
// the threshold collapsed to 0, and `KeyExhausted < 0` is impossible
// for non-negative counters — so EVERY single-commit job was falsely
// reported as a failure even when its one commit resolved via the DB
// cache and no API call was made. 569 such false-positive ERRORs
// appeared in the May 9–12 production log, drowning out real
// key-exhaustion events.
//
// Correct form: failure if MORE than 50% of commits failed due to key
// exhaustion. Integer-arithmetic equivalent: success iff
// `KeyExhausted * 2 <= TotalCommits`. This treats 50%-exhausted as
// the inclusive success boundary (matches the original "more than
// 50%" docstring), and correctly identifies zero key exhaustion as
// success at any TotalCommits including 1.
func (r *ResolveResult) IsSuccess() bool {
	if r.TotalCommits == 0 {
		return true
	}
	return r.KeyExhausted*2 <= r.TotalCommits
}

// ShouldAbort422 returns true when the resolver should stop making API calls
// because too many consecutive 422 "No commit found" errors indicate the
// commits in the database don't belong to this repo (e.g., stale clone data
// from a previous repo_id assignment).
func (r *ResolveResult) ShouldAbort422() bool {
	return r.Consecutive422 >= 50
}

// ResolveCommits resolves all unresolved commits for a repo.
// Only works for GitHub repos (GitLab commit resolution uses a different API).
func (r *CommitResolver) ResolveCommits(ctx context.Context, repoID int64, owner, repo string) (*ResolveResult, error) {
	result := &ResolveResult{}
	runStart := time.Now()

	dbCommits, err := r.store.GetUnresolvedCommits(ctx, repoID)
	unresolvedQuery := time.Since(runStart)
	if err != nil {
		return result, fmt.Errorf("querying unresolved commits: %w", err)
	}
	// Convert to local type.
	commits := make([]unresolvedCommit, len(dbCommits))
	for i, c := range dbCommits {
		commits[i] = unresolvedCommit{Hash: c.Hash, Email: c.Email}
	}
	result.TotalCommits = len(commits)

	if len(commits) == 0 {
		return result, nil
	}

	// The record of unresolved addresses, read once for the run's
	// addresses. A failed read ends the run with its error: read as "no
	// address is held" it would send every held address to GitHub
	// again, which is the cost the record exists to save (SR-5). The next
	// job tries again. A stop is returned as it is and logged nowhere.
	if err := r.loadUnresolvedRun(ctx, commits); err != nil {
		return result, fmt.Errorf("loading the unresolved-address state: %w", err)
	}

	r.logger.Info("resolving commit authors",
		"repo_id", repoID, "owner", owner, "repo", repo,
		"unresolved", len(commits),
		"unresolved_query", unresolvedQuery.Round(time.Millisecond)) // worklist item 75

	for i, cmt := range commits {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		if i%commitEpochCheckEvery == 0 {
			r.syncCaches(ctx, result)
		}
		author, cached, err := r.resolveOne(ctx, repoID, owner, repo, cmt, result)
		login := author.login
		if errors.Is(err, context.Canceled) {
			return result, err // shutdown, not a failure (pass 35)
		}
		if errors.Is(err, errNotOnDefaultBranch) {
			result.NotOnDefaultBranch++
			continue
		}
		if errors.Is(err, errTransientMemo) {
			result.TransientSkipped++
			continue
		}
		if err != nil {
			// Distinguish key exhaustion from other errors — key exhaustion means
			// we should stop trying (all subsequent calls will fail too).
			// Typed (v0.29.70): the error text carries the request URL, so a
			// text match read a repository named "…invalidated…" as exhaustion.
			if isKeyExhaustion(err) {
				result.KeyExhausted = result.TotalCommits - result.accounted()
				r.logger.Error("commit resolution aborted: no API keys available",
					"repo_id", repoID,
					"resolved_so_far", result.resolved(),
					"remaining", result.KeyExhausted)
				break
			}
			// Track consecutive 422 "No commit found" errors. These mean the
			// commit SHAs in the database don't exist in this repo (usually caused
			// by a stale bare clone that belonged to a different repo). After 50
			// consecutive 422s, abort — continuing would just waste API calls.
			if errors.Is(err, platform.ErrUnprocessableEntity) {
				// A 422 on a commit the default branch no longer has is
				// rewritten history, not a stale clone (worklist 73: an
				// upstream rewrite left 359 unresolved rows and the run
				// aborted at every cycle). List the branch once and skip.
				if r.loadDefaultBranch(ctx, repoID, commits) && !r.defaultBranch[cmt.Hash] {
					result.NotOnDefaultBranch++
					continue
				}
				result.Consecutive422++
				if result.ShouldAbort422() {
					remaining := result.TotalCommits - result.accounted()
					r.logger.Error("commit resolution aborted: commits do not belong to this repo",
						"repo_id", repoID, "owner", owner, "repo", repo,
						"consecutive_422", result.Consecutive422,
						"remaining", remaining,
						"hint", "the bare clone may be stale — delete the clone dir and re-collect")
					result.Errors += remaining
					break
				}
			} else {
				result.Consecutive422 = 0 // reset on non-422 error
			}
			r.logger.Warn("failed to resolve commit", "hash", cmt.Hash[:8], "error", err)
			result.Errors++
			continue
		}
		// Successful resolution (or clean skip) — reset 422 counter. The
		// rule is 0.30.4's and has no case of its own for any answer: every
		// commit handled without an error starts the fifty again, a commit
		// held by a stamp and a replay of its address included, exactly as
		// a replay from the run's cache does.
		//
		// What that costs, accepted (the plan's risk R9). A held commit
		// stands for a lookup that was not made. On a WHOLLY stale clone
		// that lookup would have answered 422 and counted; held, it starts
		// the count again. So where such a clone holds commits of addresses
		// that are held (stamped through this or another repository) fewer
		// than fifty apart in hash order, the abort does not fire: every
		// commit that is not held costs its lookup and a WARN at each run,
		// and the ERROR with the stale-clone hint is not logged. 0.30.4
		// stopped such a repository at fifty.
		//
		// The other rule (a held commit neither counts nor starts the count
		// again) was tried and is worse: a PARTLY stale clone, whose 422s
		// stand between commits of answered addresses, never aborted in
		// 0.30.4; once those addresses were held it aborted at every run,
		// and the abort ends the loop, so the commits behind it got no
		// strategy at all, the free ones included.
		result.Consecutive422 = 0

		if login == "" {
			result.Unresolved++
			if author.miss == missHeld {
				result.UnresolvedCached++
			}
			// The record of unresolved addresses: at most one write per
			// address per run (0.30.4: it was one per commit, 10.1% of
			// production statement time), and none for an address that is
			// recorded already and was not answered for in this run. The
			// stamp is written only for an answer this call got from
			// GitHub (!cached), never for one replayed from the run's
			// caches.
			if err := r.recordUnresolvedOnce(ctx, cmt.Email, author.miss == missForgeSaidNo && !cached, result); err != nil {
				return result, err // a stop, not a failure
			}
			continue
		}

		// Update commit rows with the resolved login, and with the
		// contributor row when the resolution found one.
		if err := r.store.SetCommitAuthorLogin(ctx, repoID, cmt.Hash, login, author.cntrbID); err != nil {
			// Round-8 class sweep: warn-and-continue per commit, and
			// result.Errors reaches the key-exhaustion accounting — so a
			// shutdown both flooded the log and could report "commit
			// resolution FAILED" for a clean stop.
			if errors.Is(err, context.Canceled) {
				return result, err
			}
			r.logger.Warn("failed to set commit author login", "hash", cmt.Hash[:8], "error", err)
			result.Errors++
			result.WriteFailed++ // resolved, not recorded: counted once, as an error
			continue
		}

		switch {
		case author.refused != nil:
			// This author's account was refused earlier in the run: counted
			// again, and nothing written (review 22, F8).
			countRefusal(result, author.refused)
		case author.cntrbID != "":
			// The row is known (the address names it, or an earlier commit
			// of this author wrote it): the alias goes to that row.
			r.aliasForRow(ctx, author.cntrbID, cmt.Email, result)
		case author.userID > 0 && !cached:
			// Ensure contributor exists with full gh_* fields and create
			// alias; then attribute the commit to the row the account lives
			// on, and remember the row for the author's other commits.
			id, refused := r.ensureContributor(ctx, login, author.userID, cmt.Email, result)
			if refused != nil {
				known := commitAuthor{login: login, userID: author.userID, refused: refused}
				r.emailCache[cmt.Email] = known
				r.hashCache[cmt.Hash] = known
			}
			if id != "" {
				if err := r.store.SetCommitAuthorLogin(ctx, repoID, cmt.Hash, login, id); err != nil {
					if errors.Is(err, context.Canceled) {
						return result, err
					}
					// The login is on the commit; the login backfill below may
					// still attribute it. Logged, not counted as an error: the
					// commit is resolved and recorded.
					r.logger.Warn("failed to attribute the commit to its contributor", "hash", cmt.Hash[:8], "cntrb_id", id, "error", err)
				}
				known := commitAuthor{login: login, userID: author.userID, cntrbID: id}
				r.emailCache[cmt.Email] = known
				r.hashCache[cmt.Hash] = known
			}
		default:
			// Resolved to a login (and maybe a number) with no row: the
			// alias goes to the one live row that login names, if one does.
			r.ensureAlias(ctx, login, author.userID, cmt.Email, result)
		}
	}

	if result.NotOnDefaultBranch > 0 {
		r.logger.Info("commit resolution: unresolved commits no longer on the default branch were skipped (history rewritten upstream) — their rows are kept",
			"repo_id", repoID, "owner", owner, "repo", repo, "skipped", result.NotOnDefaultBranch)
	}
	// One line for every failed write of the record in this run, not one
	// per address (the v0.27.91 flood rule). A stop never reaches here: the
	// loop returned.
	if result.UnresolvedRecordFailed > 0 {
		r.logger.Warn("commit resolution: unresolved addresses could not be recorded; each is asked about again at the next collection",
			"repo_id", repoID, "owner", owner, "repo", repo,
			"failed", result.UnresolvedRecordFailed, "first_error", r.unresolved.firstErr)
	}

	// Bulk backfill: connect commits to contributors via cmt_ght_author_id.
	backfillStart := time.Now()
	backfilled, err := r.store.BackfillCommitAuthorIDs(ctx, repoID)
	n := backfilled.Written
	result.Backfill = backfilled
	backfill := time.Since(backfillStart) // worklist item 75: up to 4,034 s on a production fleet
	if err != nil {
		// Round-8 burn-down: a cancelled context is a `stop serve`, not a
		// defect. Only the log is suppressed — surrounding behaviour is
		// unchanged and the work is retried on the next cycle.
		if !errors.Is(err, context.Canceled) {
			r.logger.Warn("backfill cmt_ght_author_id failed", "repo_id", repoID, "duration", backfill.Round(time.Millisecond), "error", err)
		}
	} else if n > 0 {
		r.logger.Info("backfilled cmt_ght_author_id", "repo_id", repoID, "rows", n, "duration", backfill.Round(time.Millisecond))
	}

	logLevel := slog.LevelInfo
	status := "complete"
	if !result.IsSuccess() {
		logLevel = slog.LevelError
		status = "FAILED (no API keys available — most commits unresolved)"
	}
	r.logger.Log(ctx, logLevel, "commit resolution "+status,
		"repo_id", repoID, // worklist items 75/76
		"duration", time.Since(runStart).Round(time.Millisecond),
		"backfill_duration", backfill.Round(time.Millisecond),
		"search_attempts", result.SearchAttempts,
		"search_time", result.SearchTime.Round(time.Millisecond),
		"total", result.TotalCommits,
		"noreply", result.ResolvedNoreply,
		"db_hit", result.ResolvedDBHit,
		"api", result.ResolvedAPI,
		"search", result.ResolvedSearch,
		"commit_search", result.ResolvedCommitSearch,
		"unresolved", result.Unresolved,
		// 0.30.5: of the unresolved commits, those not asked about because
		// their address holds a fresh "no account" stamp; the addresses
		// stamped by this run; what the commit lookups that found no author
		// answered; the record writes that failed.
		"unresolved_cached", result.UnresolvedCached,
		"addresses_stamped", result.AddressesStamped,
		"lookup_no_link", result.LookupNoLink,
		"lookup_not_found", result.LookupNotFound,
		"lookup_unrecognised", result.LookupNotTheCommit,
		"unresolved_record_failed", result.UnresolvedRecordFailed,
		"key_exhausted", result.KeyExhausted,
		"transient_skipped", result.TransientSkipped,
		"not_on_default_branch", result.NotOnDefaultBranch,
		"write_failed", result.WriteFailed,
		"errors", result.Errors,
		"contribs_created", result.ContribsCreated,
		"contribs_updated", result.ContribsUpdated,
		"aliases", result.AliasesCreated,
		"db_hit_profile_copy_checks", result.ProfileCopyChecks,
		// What attribution by login left (review 17, R17-2): commits whose
		// login names no one live row, counted, in this one line.
		"aliases_login_names_no_single_row", result.AliasesNoSingleRow,
		"accounts_on_deleted_rows", result.AccountsOnDeletedRows,
		"accounts_on_two_live_rows", result.AccountsOnTwoLiveRows,
		"cached_rows_merged_away", result.CachedRowsMergedAway,
		"aliases_not_written_row_merged", result.AliasesOnMergedRows,
		"canonicals_not_written_row_merged", result.CanonicalsOnMergedRows,
		"backfill_logins_on_several_rows", result.Backfill.LoginsOnSeveralRows,
		"backfill_commit_rows_on_several_rows", result.Backfill.RowsOnSeveralRows,
		"backfill_logins_only_on_deleted_rows", result.Backfill.LoginsOnlyOnDeletedRows,
		"backfill_commit_rows_only_on_deleted_rows", result.Backfill.RowsOnlyOnDeletedRows)

	return result, nil
}

// resolveOne tries all strategies to resolve a single commit's author.
// Returns the author (its login empty when none was found), whether it came
// from the run's caches, and an error.
func (r *CommitResolver) resolveOne(ctx context.Context, repoID int64, owner, repo string, cmt unresolvedCommit, result *ResolveResult) (commitAuthor, bool, error) {
	email := cmt.Email

	// Check hash cache first.
	if author, ok := r.hashCache[cmt.Hash]; ok {
		if author.login != "" {
			result.ResolvedDBHit++
		}
		return author, true, nil
	}

	// Check email cache.
	if author, ok := r.emailCache[email]; ok {
		if author.login != "" {
			result.ResolvedDBHit++
			r.hashCache[cmt.Hash] = author
		}
		return author, true, nil
	}

	// Strategy 1: Parse noreply email (free, no API call).
	if info := ParseNoreplyEmail(email); info != nil {
		author := commitAuthor{login: info.Login, userID: info.UserID}
		r.emailCache[email] = author
		r.hashCache[cmt.Hash] = author
		result.ResolvedNoreply++
		return author, false, nil
	}

	// Skip automation/junk emails and non-email strings (names, etc.)
	// (IsAutomationEmail ⊇ IsBotEmail — review 2026-08-30 #12: a relay
	// address as a commit author must never acquire an alias/identity.)
	if IsAutomationEmail(email) || email == "" || !strings.Contains(email, "@") {
		r.emailCache[email] = commitAuthor{}
		r.hashCache[cmt.Hash] = commitAuthor{}
		return commitAuthor{}, false, nil
	}

	// Strategy 2: DB lookup by email. A DB error is returned, not read as
	// "not in the DB" (SR-5; worklist item 17): the API strategies would
	// otherwise spend calls, and resolve, for an email the store knew.
	// The ROW the address names comes back with its login (review 17,
	// R17-3): the commit is attributed to that row.
	found, err := r.store.FindContributorByEmail(ctx, email)
	if err != nil {
		return commitAuthor{}, false, fmt.Errorf("look up email in the store: %w", err)
	}
	if found.Login != "" {
		author := commitAuthor{login: found.Login, userID: found.GHUserID, cntrbID: found.CntrbID}
		r.emailCache[email] = author
		r.hashCache[cmt.Hash] = author
		result.ResolvedDBHit++
		// The row's mirror profile, from the identity row of the account
		// its mirror names, as the API arm's upsert copies it (0.29.331):
		// another writer may have given the row its login and number
		// without it (the staged processor's resolver writes only those),
		// and the API arm no longer runs for an address the store knows.
		r.copyProfile(ctx, found.CntrbID, result)
		return author, false, nil
	}

	// Once the default branch is listed, a commit not on it gets no API
	// lookup (worklist 73): the SHA lookup answers 422 for it, and the
	// email search was never reached for a 422. The free strategies above
	// still ran (final review F1 of v0.29.69).
	if r.defaultBranch != nil && !r.defaultBranch[cmt.Hash] {
		return commitAuthor{}, false, errNotOnDefaultBranch
	}

	// The hold (0.30.5): GitHub answered "no account" for this address
	// within the hold (its fresh stamp, loaded at the start of the run or
	// written earlier in it), so it is asked nothing: neither the commit
	// lookup nor the searches. The answer is GitHub's about the
	// ADDRESS: the commit lookup names the account linked to the author's
	// address when asked, so another commit of the address gets the same
	// answer until its owner links it. Here and not earlier: the database
	// lookup above has already run, so an address the store has learned
	// since resolves at once and the stamp only ever delays the API path.
	// The stamp is GitHub's answer, platform 1's: this resolver runs for
	// GitHub repositories only, against the deployment's one GitHub API,
	// and that server wrote every stamp the record holds while
	// github.base_url is not changed (after a change the record still holds
	// the other server's stamps, and they hold addresses against the new
	// server until they expire). It holds no identity.
	//
	// The address is cached for the run, so its other commits are answered
	// from the cache without another database lookup. So is the commit, as
	// after every other answer: the run reads distinct pairs of hash and
	// author address, and a commit whose rows carry two addresses arrives
	// twice; its second arrival takes this answer by its hash and is not
	// looked up under the other address.
	if r.unresolved != nil && r.unresolved.fresh[model.EmailKey(email)] {
		held := commitAuthor{miss: missHeld}
		r.emailCache[email] = held
		r.hashCache[cmt.Hash] = held
		return held, false, nil
	}

	// Strategy 3: GitHub Commits API. Only the account linked to the
	// AUTHOR's address is an answer.
	lookup, err := r.githubCommitLookup(ctx, owner, repo, cmt.Hash)
	if err != nil {
		return commitAuthor{}, false, err
	}
	switch lookup.outcome {
	case lookupLinked:
		author := commitAuthor{login: lookup.author.Login, userID: lookup.author.UserID}
		r.emailCache[email] = author
		r.hashCache[cmt.Hash] = author
		result.ResolvedAPI++
		return author, false, nil
	case lookupNoLink:
		result.LookupNoLink++
	case lookupNotOnForge:
		result.LookupNotFound++
	case lookupNotTheCommit:
		result.LookupNotTheCommit++
	}

	// Strategy 4: shared API tail — GitHub Search API, then global
	// commit-search (the shared resolver, summary/12 §5g). Skipped for an
	// email whose search already failed without an answer this run (the
	// memo; the SHA lookup above still had its chance). commit-search
	// resolves private-profile-email authors that user-search misses, and
	// it now yields the gh_user_id too (the old githubEmailSearch returned
	// login only).
	if r.transient[email] {
		return commitAuthor{}, false, errTransientMemo
	}
	searchStart := time.Now()
	login, ghUserID, source, err := ResolveEmailViaAPI(ctx, r.searchClient, email)
	// Worklist item 76: what the email searches cost this repository (the
	// time includes the search API's rate-limit waits).
	result.SearchAttempts++
	result.SearchTime += time.Since(searchStart)
	if err != nil && !platform.IsDefinitiveAnswer(err) {
		if !errors.Is(err, context.Canceled) {
			r.transient[email] = true // the rest of the run skips this email's search
		}
		return commitAuthor{}, false, err
	}
	// Whether the searches ended with an answer ABOUT THE ADDRESS, which is
	// what the "no account" stamp needs beside the commit lookup's answer:
	// no error (and, below, no hit: both searches found no one), or the
	// 422 with which GitHub says the address itself cannot be searched
	// (platform.ErrUnprocessableEntity; the pair ends at it). Every other
	// search error the platform calls definitive (a plain 403, a 404, 410,
	// 451, 409, 204, 400, the redirect cap) is about the key, the path or
	// the request: the commit is handled as before, and the address is not
	// stamped. One key the forge refuses would otherwise stamp every
	// address whose search drew it.
	searchAnsweredAboutAddress := err == nil || errors.Is(err, platform.ErrUnprocessableEntity)
	if err != nil {
		// The search gave a DEFINITIVE answer that is not a hit
		// (platform.IsDefinitiveAnswer: a rejected request such as the 422
		// on a malformed address "m - @ - halle.us", or a ClassSkip answer
		// like not-found): a no-match, the answer the scheduler's search
		// sweep already stamps. It falls through to
		// the not-found path so the miss is cached for the run — it used
		// to be an error per commit, re-searched every time, and fed
		// Consecutive422, the stale-clone abort meant for commit SHAs
		// (2026-09-23 log review).
		r.logger.Debug("commit author email search gave a definitive no-match", "email", email, "error", err)
		login = ""
	}
	if login != "" {
		author := commitAuthor{login: login, userID: ghUserID}
		r.emailCache[email] = author
		r.hashCache[cmt.Hash] = author
		if source == EmailSourceCommitSearch {
			result.ResolvedCommitSearch++
		} else {
			result.ResolvedSearch++
		}
		return author, false, nil
	}

	// Not found. Whether GitHub has now ANSWERED "no account" for the
	// address is decided here and nowhere else, and it takes two proofs
	// about the address. One: the commit lookup of THIS call answered 200
	// with no account linked to the author. A 404 says the commit is not on
	// GitHub and nothing about the address; an answer that was not the
	// commit asked about says nothing at all. Two: the searches ended with
	// an answer about the address (searchAnsweredAboutAddress above: no
	// match from both, or the 422 that refuses the address itself). This
	// point is also reached after a search error that is definitive and
	// not about the address; that is not the second proof. (A search that
	// failed without an answer returned above, as did the transient memo,
	// a stop and key exhaustion.) Only the proven "no" is stamped (SR-3).
	// It is the answer of the deployment's one GitHub server (platform 1:
	// github.com, or the GitHub Enterprise server github.base_url names),
	// and the record has no column for which server answered: accounts are
	// per server, so a resolver for a second server must neither read this
	// stamp as its own "no" nor write its own answer under it.
	miss := commitAuthor{miss: missPlain}
	if lookup.outcome == lookupNoLink && searchAnsweredAboutAddress {
		miss.miss = missForgeSaidNo
	}
	r.emailCache[email] = miss
	r.hashCache[cmt.Hash] = miss
	return miss, false, nil
}

// loadUnresolvedRun reads the record of unresolved addresses for the run's
// distinct author addresses (a string with no "@" is not one and is not
// asked about) and makes it the run's view. The store answers in the
// spellings it was asked in; they are keyed here by model.EmailKey.
func (r *CommitResolver) loadUnresolvedRun(ctx context.Context, commits []unresolvedCommit) error {
	seen := make(map[string]bool)
	var addrs []string
	for _, c := range commits {
		if c.Email == "" || !strings.Contains(c.Email, "@") || seen[c.Email] {
			continue
		}
		seen[c.Email] = true
		addrs = append(addrs, c.Email)
	}
	run := &unresolvedRun{present: make(map[string]bool), fresh: make(map[string]bool), recorded: make(map[string]bool)}
	if len(addrs) > 0 {
		present, fresh, err := r.loadUnresolved(ctx, addrs)
		if err != nil {
			return err
		}
		for a := range present {
			run.present[model.EmailKey(a)] = true
		}
		for a := range fresh {
			run.fresh[model.EmailKey(a)] = true
		}
	}
	r.unresolved = run
	return nil
}

// recordUnresolvedOnce makes the run's one write to the record of unresolved
// addresses for an address, the first time one of its commits ends
// unresolved:
//
//   - forgeSaidNo (GitHub has just answered "no account" for it,
//     missForgeSaidNo): the stamp. Once stored, the address is fresh for
//     the rest of the run, so another spelling of it makes no request;
//   - otherwise, when the address has no row yet: its first-seen row, with
//     no stamp. An automation or junk address gets this and nothing more;
//   - otherwise nothing: it is recorded, and nothing new is known of it.
//
// A failed write is counted, kept for the run's one WARN and not tried
// again in the run; the address is then not treated as held. Only a stop
// (the run's context is done) is returned.
func (r *CommitResolver) recordUnresolvedOnce(ctx context.Context, addr string, forgeSaidNo bool, result *ResolveResult) error {
	if addr == "" || !strings.Contains(addr, "@") {
		return nil
	}
	run, key := r.unresolved, model.EmailKey(addr)
	if run.recorded[key] {
		return nil
	}
	run.recorded[key] = true
	var err error
	switch {
	case forgeSaidNo:
		if err = r.recordUnresolved(ctx, addr, true); err == nil {
			run.fresh[key] = true
			result.AddressesStamped++
		}
	case !run.present[key]:
		err = r.recordUnresolved(ctx, addr, false)
	}
	if err == nil {
		return nil
	}
	// A write that failed on a run that is being stopped is the stop: it is
	// returned, and nothing is counted or logged for it.
	if cerr := ctx.Err(); cerr != nil {
		return cerr
	}
	result.UnresolvedRecordFailed++
	if run.firstErr == nil {
		run.firstErr = err
	}
	return nil
}

// ghCommitAuthor holds the fields we extract from the GitHub Commits API.
type ghCommitAuthor struct {
	Login  string
	UserID int64
	NodeID string
	// All the gh_* profile fields.
	AvatarURL         string
	HTMLURL           string
	GravatarID        string
	URL               string
	FollowersURL      string
	FollowingURL      string
	GistsURL          string
	StarredURL        string
	SubscriptionsURL  string
	OrganizationsURL  string
	ReposURL          string
	EventsURL         string
	ReceivedEventsURL string
	Type              string
	SiteAdmin         bool
	// From commit.author (git-level).
	Name  string
	Email string
}

// lookupOutcome is what the commit lookup said of a commit's author. The
// zero value is none of them: a lookup that failed returns it with its
// error.
type lookupOutcome int

const (
	// lookupLinked: an account is linked to the author's address.
	lookupLinked lookupOutcome = iota + 1
	// lookupNoLink: GitHub answered for the commit that was asked about
	// and no account is linked to its author's address. The one answer the
	// "no account" stamp may rest on.
	lookupNoLink
	// lookupNotOnForge: 404. The commit is not on GitHub (or the
	// repository is not visible): nothing is said about the address.
	lookupNotOnForge
	// lookupNotTheCommit: a 200 whose body is not the commit that was asked
	// about (no sha, or another one) and names no author account. No real
	// answer of the endpoint has this shape; a proxy's or a gateway's may.
	// It proves nothing about the address, so nothing is stamped on it.
	lookupNotTheCommit
)

// commitLookup is the commit lookup's answer: the outcome and, for
// lookupLinked only, the author's account.
type commitLookup struct {
	outcome lookupOutcome
	author  ghCommitAuthor
}

// githubCommitLookup calls GET /repos/{owner}/{repo}/commits/{sha} and
// answers with the account linked to the commit's AUTHOR, or with which
// kind of "no author" the forge gave (the caller stamps an address only
// over lookupNoLink). Any failure but a 404 is the error (SR-16).
func (r *CommitResolver) githubCommitLookup(ctx context.Context, owner, repo, sha string) (commitLookup, error) {
	path := fmt.Sprintf("/repos/%s/%s/commits/%s", owner, repo, sha)

	// v0.28.18: ETag-free — a body-decoding reader cannot use a 304.
	resp, err := r.http.Get(platform.WithoutETag(ctx), path)
	if err != nil {
		// The typed sentinel, never the error's text (old problem O4, SR-5:
		// a 422 whose URL contained "not found" read as a definitive 404).
		if errors.Is(err, platform.ErrNotFound) {
			return commitLookup{outcome: lookupNotOnForge}, nil
		}
		return commitLookup{}, err
	}
	defer resp.Body.Close()
	return decodeCommitLookup(resp.Body, sha)
}

// decodeCommitLookup reads a 200 answer of the commit endpoint for the
// commit sha.
//
// Only the top-level "author" is read as an account: the GitHub account
// linked to the address the commit was AUTHORED with, null when there is
// none. The answer's committer account is not decoded at all (0.30.5).
// Until then a commit whose author had no account was answered with the
// committer's, and the run credited the author's commits to it and wrote
// the author's address as its alias: GitHub's own web-edit and merge
// account, mirror bots and maintainers who apply patches collected other
// people's addresses that way. No rule on names or addresses replaces it:
// a committer whose name equals the author's is still not the author, and
// an author no account is linked to stays unresolved (SR-6).
//
// A 200 with no author account is lookupNoLink only when the body is the
// commit that was asked about (its sha, in any letter case); otherwise it
// is lookupNotTheCommit. A body that does not decode is an error.
func decodeCommitLookup(body io.Reader, sha string) (commitLookup, error) {
	var data struct {
		SHA    string `json:"sha"`
		Author *struct {
			Login             string `json:"login"`
			ID                int64  `json:"id"`
			NodeID            string `json:"node_id"`
			AvatarURL         string `json:"avatar_url"`
			GravatarID        string `json:"gravatar_id"`
			URL               string `json:"url"`
			HTMLURL           string `json:"html_url"`
			FollowersURL      string `json:"followers_url"`
			FollowingURL      string `json:"following_url"`
			GistsURL          string `json:"gists_url"`
			StarredURL        string `json:"starred_url"`
			SubscriptionsURL  string `json:"subscriptions_url"`
			OrganizationsURL  string `json:"organizations_url"`
			ReposURL          string `json:"repos_url"`
			EventsURL         string `json:"events_url"`
			ReceivedEventsURL string `json:"received_events_url"`
			Type              string `json:"type"`
			SiteAdmin         bool   `json:"site_admin"`
		} `json:"author"`
		Commit struct {
			Author struct {
				Name  string `json:"name"`
				Email string `json:"email"`
			} `json:"author"`
		} `json:"commit"`
	}

	if err := json.NewDecoder(body).Decode(&data); err != nil {
		return commitLookup{}, fmt.Errorf("decoding commit API response: %w", err)
	}

	if data.Author != nil && data.Author.Login != "" {
		return commitLookup{outcome: lookupLinked, author: ghCommitAuthor{
			Login:             data.Author.Login,
			UserID:            data.Author.ID,
			NodeID:            data.Author.NodeID,
			AvatarURL:         data.Author.AvatarURL,
			HTMLURL:           data.Author.HTMLURL,
			GravatarID:        data.Author.GravatarID,
			URL:               data.Author.URL,
			FollowersURL:      data.Author.FollowersURL,
			FollowingURL:      data.Author.FollowingURL,
			GistsURL:          data.Author.GistsURL,
			StarredURL:        data.Author.StarredURL,
			SubscriptionsURL:  data.Author.SubscriptionsURL,
			OrganizationsURL:  data.Author.OrganizationsURL,
			ReposURL:          data.Author.ReposURL,
			EventsURL:         data.Author.EventsURL,
			ReceivedEventsURL: data.Author.ReceivedEventsURL,
			Type:              data.Author.Type,
			SiteAdmin:         data.Author.SiteAdmin,
			Name:              data.Commit.Author.Name,
			Email:             data.Commit.Author.Email,
		}}, nil
	}

	// No account is linked to the author. Whatever account committed the
	// commit plays no part.
	if sha == "" || !strings.EqualFold(data.SHA, sha) {
		return commitLookup{outcome: lookupNotTheCommit}, nil
	}
	return commitLookup{outcome: lookupNoLink}, nil
}

// (githubEmailSearch removed v0.25.x — its Search-API logic now lives in the
// shared github.Client.SearchUserByEmail, invoked via ResolveEmailViaAPI in
// Strategy 4, which also adds the global commit-search fallback.)

// ensureContributor creates or updates a contributor with full gh_* fields.
// The cntrb_id is the one the store derives for the GitHub account
// (db.GitHubUserContributorID, the one derivation: this file spelled a
// second one). An account with no positive number derives none and is not
// written: counted and logged, as a write that failed.
//
// It returns the contributor row the account lives on, "" when nothing was
// written.
func (r *CommitResolver) ensureContributor(ctx context.Context, login string, ghUserID int64, commitEmail string, result *ResolveResult) (string, error) {
	desiredID, idErr := db.GitHubUserContributorID(ghUserID)
	if idErr != nil {
		r.logger.Warn("no contributor id derives for the resolved GitHub account; the contributor is not written",
			"login", login, "gh_user_id", ghUserID, "error", idErr)
		result.Errors++
		result.WriteFailed++ // resolved, not recorded: counted once, as an error
		return "", nil
	}

	created, actualID, err := r.store.UpsertContributorFull(ctx, desiredID, login, ghUserID, commitEmail)
	if errors.Is(err, db.ErrAccountOnADeletedRow) || errors.Is(err, db.ErrAccountOnTwoLiveRows) {
		// A soft-deleted row is never an attribution target (review 18,
		// M2), and an account on two live rows gets nothing more (L4; the
		// store logged it at WARN with both ids): no alias, no attribution.
		// Returned so that the run counts it and keeps it for the author's
		// later commits.
		countRefusal(result, err)
		return "", err
	}
	if err != nil {
		// Round-8 class sweep: a shutdown must not count as a resolve
		// error — result.Errors reaches the key-exhaustion accounting.
		// The caller's loop-top ctx guard ends the pass on the next
		// iteration.
		if errors.Is(err, context.Canceled) {
			return "", nil
		}
		r.logger.Warn("failed to upsert contributor", "login", login, "error", err)
		result.Errors++
		result.WriteFailed++ // resolved, not recorded: counted once, as an error
		return "", nil
	}
	if created {
		result.ContribsCreated++
	} else {
		result.ContribsUpdated++
	}
	// UpsertContributorFull copied the account's profile onto the row: a
	// later database hit on it asks nothing more this run.
	r.markProfileCopied(actualID)

	// Create alias using the actual cntrb_id (may differ from desiredID
	// if the login already existed under a different UUID).
	if !model.NeverAnAliasEmail(commitEmail) && !r.writeAlias(ctx, actualID, commitEmail, result) {
		// The alias step found the row soft-deleted by a merge meanwhile
		// (counted there): the resolver KNOWS the id is dead, so it is not
		// returned, attributed or cached (review 31, R31-4); the author's
		// next commit is resolved again.
		return "", nil
	}
	return actualID, nil
}

// copyProfile asks the store, once per contributor row per run, to copy the
// profile of the GitHub account the row's mirror names into its empty mirror
// columns (db.FillGitHubMirrorProfile: backfillGHColumns, the one writer of
// that copy). The store logs a failure and the resolution goes on; the
// commit is still stamped resolved, so a later run asks again only when it
// meets another unresolved commit of the row.
func (r *CommitResolver) copyProfile(ctx context.Context, cntrbID string, result *ResolveResult) {
	if cntrbID == "" || r.profileCopied[cntrbID] {
		return
	}
	r.markProfileCopied(cntrbID)
	r.store.FillGitHubMirrorProfile(ctx, cntrbID)
	result.ProfileCopyChecks++
}

// markProfileCopied records that the row's profile copy was asked for this
// run. The map is made on first use (a read of a nil map answers false).
func (r *CommitResolver) markProfileCopied(cntrbID string) {
	if cntrbID == "" {
		return
	}
	if r.profileCopied == nil {
		r.profileCopied = make(map[string]bool)
	}
	r.profileCopied[cntrbID] = true
}

// commitEpochCheckEvery is how many commits the run resolves between two
// checks of its caches against the contributor merge epoch: the staged
// processor's batch (processBatchSize), so that both caches of contributor
// ids are checked at the same grain, once per batch and never per hit.
const commitEpochCheckEvery = processBatchSize

// syncCaches checks the address and commit caches against the contributor
// merge epoch (db.MergeEpochGuard): when it moved since they were last
// checked, the entries naming a soft-deleted row are dropped (past
// db.MergeEpochRevalidateMax DISTINCT ids, every entry that carries an id),
// so a later commit of that author is resolved again (to the row the merge
// kept) instead of attributed to the dead row. Entries with no id (cached
// misses and refusals) are neither counted nor dropped. A failed check
// keeps the caches and is logged.
func (r *CommitResolver) syncCaches(ctx context.Context, result *ResolveResult) {
	dead, dropAll, err := r.epochGuard.Stale(ctx, r.store, func() []string {
		seen := map[string]bool{}
		var ids []string
		for _, m := range []map[string]commitAuthor{r.emailCache, r.hashCache} {
			for _, a := range m {
				if a.cntrbID != "" && !seen[a.cntrbID] {
					seen[a.cntrbID] = true
					ids = append(ids, a.cntrbID)
				}
			}
		}
		return ids
	})
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			r.logger.Warn("commit resolution: the merge epoch or the cached contributors could not be read; the caches are kept as they are", "error", err)
		}
		return
	}
	for _, m := range []map[string]commitAuthor{r.emailCache, r.hashCache} {
		for k, a := range m {
			// An entry with no contributor (a cached miss, a refusal) names
			// no row a merge can take: kept (review 31, R31-1).
			if a.cntrbID != "" && (dropAll || dead[a.cntrbID]) {
				delete(m, k)
				result.CachedRowsMergedAway++
			}
		}
	}
}

// writeAlias keeps a commit email as an alias of a contributor row: the
// commit resolver's one alias write. A row a merge soft-deleted meanwhile
// gets none (db.ErrContributorRowIsDeleted; review 28, F6): counted in the
// run's line, not logged as a failure, and reported as false so the caller
// writes nothing more to that row.
func (r *CommitResolver) writeAlias(ctx context.Context, cntrbID, commitEmail string, result *ResolveResult) (rowLive bool) {
	err := r.store.EnsureContributorAlias(ctx, cntrbID, commitEmail, "aveloxis-commit-resolver", "GitHub API")
	if err == nil {
		result.AliasesCreated++
		return true
	}
	if errors.Is(err, db.ErrContributorRowIsDeleted) {
		result.AliasesOnMergedRows++
		return false
	}
	if errors.Is(err, context.Canceled) {
		// Round-8 burn-down: a cancelled context is a `stop serve`, not a
		// defect; the work is retried on the next cycle.
		return true
	}
	r.logger.Warn("failed to create alias", "email", commitEmail, "error", err)
	return true
}

// countRefusal counts a commit whose account's upsert was refused, by the
// refusal's kind (in the run's one line).
func countRefusal(result *ResolveResult, err error) {
	if errors.Is(err, db.ErrAccountOnADeletedRow) {
		result.AccountsOnDeletedRows++
	} else {
		result.AccountsOnTwoLiveRows++
	}
}

// ensureAlias creates an alias for a commit email when we resolved the login
// but don't have a gh_user_id (resolved via DB lookup or Search API).
//
// ghUserID is the GitHub user number the resolution came with, and goes to
// the lookup as it is: a login is not an identity, several live rows may
// carry one gh_login, and the lookup answers with none unless the number
// or the login alone names ONE row (FindContributorIDByLogin). It is
// reached for an author with no known row: a search answer with no number,
// or an author of the run's caches whose upsert did not write a row (then
// with its number). No alias is made, and the skip is counted, when the
// lookup answers none.
func (r *CommitResolver) ensureAlias(ctx context.Context, login string, ghUserID int64, commitEmail string, result *ResolveResult) {
	if model.NeverAnAliasEmail(commitEmail) {
		return
	}
	// Look up the contributor by login to get their cntrb_id.
	cntrbID, err := r.store.FindContributorIDByLogin(ctx, login, ghUserID)
	if err != nil {
		// Logged (everything that errors is): the login already landed on the
		// commit, so nothing revisits it — the alias is what this run loses.
		if !errors.Is(err, context.Canceled) {
			r.logger.Warn("failed to look the contributor up for its alias", "login", login, "error", err)
		}
		return
	}
	if cntrbID == "" {
		// The login names no one live row: no alias. Counted, and reported
		// in the run's one line (review 17, R17-2: the skip was silent).
		result.AliasesNoSingleRow++
		return
	}
	r.aliasForRow(ctx, cntrbID, commitEmail, result)
}

// aliasForRow keeps a commit email as an alias of the contributor row the
// commit's author was resolved to, and backfills the row's canonical
// address from it when it has none.
func (r *CommitResolver) aliasForRow(ctx context.Context, cntrbID, commitEmail string, result *ResolveResult) {
	if model.NeverAnAliasEmail(commitEmail) {
		return
	}
	if !r.writeAlias(ctx, cntrbID, commitEmail, result) {
		return // merged away meanwhile: no canonical written to it either
	}
	r.writeCanonical(ctx, cntrbID, commitEmail, result)
}

// writeCanonical is the canonical half of aliasForRow.
//
// v0.25.6: also backfill cntrb_canonical from the commit email when
// the contributor row does not have one yet. SetContributorCanonical
// writes only an empty or absent canonical, so an existing value is
// preserved: a real canonical is never overwritten with a commit author
// email. Closes a long-standing gap where strategies 2 (DB lookup) and 4
// (Search API) populated the alias table but left cntrb_canonical empty on
// the parent contributor row, suppressing the email-canonical join path
// downstream.
func (r *CommitResolver) writeCanonical(ctx context.Context, cntrbID, commitEmail string, result *ResolveResult) {
	err := r.store.SetContributorCanonical(ctx, cntrbID, commitEmail)
	if errors.Is(err, db.ErrContributorRowIsDeleted) {
		// The row was soft-deleted by a merge since the alias: no canonical
		// written to it (review 34, R34-5), counted.
		result.CanonicalsOnMergedRows++
		return
	}
	if err != nil {
		// Round-8 burn-down: a cancelled context is a `stop serve`, not a
		// defect. Only the log is suppressed — surrounding behaviour is
		// unchanged and the work is retried on the next cycle.
		if errors.Is(err, context.Canceled) {
			return
		}
		r.logger.Warn("failed to backfill canonical", "cntrb_id", cntrbID, "email", commitEmail, "error", err)
	}
}

// isKeyExhaustion reports whether err means the key pool can serve no
// request: empty (ErrNoKeys) or every key invalidated. Decided on the
// pool's typed errors, never on text (SR-5).
func isKeyExhaustion(err error) bool {
	return errors.Is(err, platform.ErrNoKeys) || errors.Is(err, platform.ErrAllKeysInvalidated)
}
