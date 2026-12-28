// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// Collector orchestrates a one-shot collection for a single repository
// (`aveloxis collect`). Since v0.26.2 its API phases DELEGATE to the
// same staged pipeline `aveloxis serve` uses (StagedCollector →
// Processor), so the one-shot path honors pr_child_mode / listing_mode
// / issue_child_mode and resolves event/message parent FKs correctly.
// The legacy direct-write phases it replaced never resolved event
// numbers into local-serial FKs — every event failed FK 23503 and was
// silently dropped (2026-07-09 data-test incident).
type Collector struct {
	client platform.Client
	store  *db.PostgresStore
	logger *slog.Logger
	platID int16
	facade *FacadeCollector
	ghKeys *platform.KeyPool // for commit resolution (GitHub only)
	// ghAPIBase is the GitHub REST host those keys belong to. Empty means
	// public GitHub. It is a REQUIRED parameter of NewWithKeys and
	// NewWithOptions — not an optional setter — so a caller holding the key
	// pool cannot omit the host it goes with (v0.29.57).
	ghAPIBase string

	// Staged-pipeline mode knobs, threaded from CollectionConfig by
	// runCollect via WithCollectionModes — the same source of truth
	// the scheduler reads. Constructor values are safe REST fallbacks
	// for direct construction in tests.
	prChildMode    string
	listingMode    string
	threadingMode  string
	shardSize      int
	issueChildMode string
}

// New creates a collector for the given platform client and database store.
// Uses the default clone directory ($HOME/aveloxis-repos).
func New(client platform.Client, store *db.PostgresStore, logger *slog.Logger) *Collector {
	home, _ := os.UserHomeDir()
	defaultDir := home + "/aveloxis-repos"
	if home == "" {
		defaultDir = os.TempDir() + "/aveloxis-repos"
	}
	return NewWithOptions(client, store, logger, nil, "", defaultDir)
}

// NewWithKeys creates a collector with GitHub keys for commit resolution,
// against the GitHub REST host those keys belong to (empty = public GitHub).
//
// ghAPIBase is a PARAMETER rather than an optional setter because commit
// resolution builds clients of its own from these keys: a caller that holds
// the pool must not be able to forget the host it goes with, which is how an
// Enterprise token reaches a third party (v0.29.57).
func NewWithKeys(client platform.Client, store *db.PostgresStore, logger *slog.Logger, ghKeys *platform.KeyPool, ghAPIBase string) *Collector {
	home, _ := os.UserHomeDir()
	defaultDir := home + "/aveloxis-repos"
	if home == "" {
		defaultDir = os.TempDir() + "/aveloxis-repos"
	}
	return NewWithOptions(client, store, logger, ghKeys, ghAPIBase, defaultDir)
}

// NewWithOptions creates a collector with all options specified.
func NewWithOptions(client platform.Client, store *db.PostgresStore, logger *slog.Logger, ghKeys *platform.KeyPool, ghAPIBase, repoCloneDir string) *Collector {
	platID := int16(client.Platform())
	return &Collector{
		client:         client,
		store:          store,
		logger:         logger,
		platID:         platID,
		facade:         NewFacadeCollector(store, logger, repoCloneDir),
		ghKeys:         ghKeys,
		ghAPIBase:      ghAPIBase,
		prChildMode:    "rest",
		listingMode:    "rest",
		threadingMode:  "single",
		shardSize:      defaultShardSize,
		issueChildMode: "rest",
	}
}

// WithCollectionModes threads the staged-pipeline mode knobs
// (pr_child_mode, listing_mode, threading_mode, shard_size,
// issue_child_mode) into the collector. runCollect passes the
// CollectionConfig values so `aveloxis collect` and `aveloxis serve`
// see identical modes and cannot diverge.
func (c *Collector) WithCollectionModes(prChild, listing, threading string, shardSize int, issueChild string) *Collector {
	if prChild != "" {
		c.prChildMode = prChild
	}
	if listing != "" {
		c.listingMode = listing
	}
	if threading != "" {
		c.threadingMode = threading
	}
	if shardSize > 0 {
		c.shardSize = shardSize
	}
	if issueChild != "" {
		c.issueChildMode = issueChild
	}
	return c
}

// collectAndProcess mirrors scheduler.collectAndProcess: stage raw API
// data via the StagedCollector, then process staged rows into
// relational tables via the Processor (which resolves event/message
// parent NUMBERS into local-serial FKs — the step whose absence made
// the legacy direct-write path drop every event with FK 23503).
// Processing is gated on a nil collect error, exactly like serve — a
// hard collect error means incomplete staging.
func (c *Collector) collectAndProcess(ctx context.Context, repoID int64, owner, repo string, since time.Time) (*CollectResult, error) {
	sc := NewStagedCollectorWithAllModes(c.client, c.store, c.logger,
		c.prChildMode, c.listingMode, c.threadingMode, c.shardSize).
		WithIssueChildMode(c.issueChildMode)
	result, err := sc.CollectRepo(ctx, repoID, owner, repo, since)
	if err == nil {
		proc := NewProcessor(c.store, c.logger)
		if procErr := proc.ProcessRepo(ctx, repoID, c.platID); procErr != nil {
			err = procErr
		}
		if result != nil {
			result.FailedRows += proc.FailedRows()
			result.FailedChildWrites += proc.FailedChildWrites()
		}
	}
	return result, err
}

// CollectResult summarizes the outcome of a collection run.
type CollectResult struct {
	// issueCommentsInline: the unified listing delivered this window's
	// issues, and with them their comments. Set by preEnumerateIfGraphQL;
	// collectMessages skips the repo-wide comment listing only then.
	issueCommentsInline bool
	Issues              int
	PullRequests        int
	Messages            int
	Events              int
	Releases            int
	Contributors        int
	CommitCount         int // from repo_info metadata, used for large-repo detection
	// InlineIssueComments and InlinePRComments are per-cycle counters
	// of conversation comments staged inline from the phase-2 unified
	// GraphQL listing and the phase-1 PR batch respectively. They are
	// SUBSETS of Messages, surfaced separately so collectMessages can
	// emit a "phase plan" log line that explains why /issues/comments
	// is being skipped (v0.22.4 item 4).
	InlineIssueComments int
	InlinePRComments    int
	Errors              []error
	// FailedRows and FailedChildWrites are what the staged processor could
	// not write (0.29.335): staged rows that failed and were marked
	// processed, and child sets of an issue or pull request (labels,
	// assignees, reviews, commits, files, meta) whose upsert failed while
	// the parent was written. Recorded in the job's last_error; they do
	// not fail the job (the scheduler's buildOutcome says why).
	FailedRows        int
	FailedChildWrites int
}

// CollectRepo runs a full collection for the given repository.
// The since parameter controls incremental vs full collection (zero = full).
func (c *Collector) CollectRepo(ctx context.Context, repoID int64, owner, repo string, since time.Time) (*CollectResult, error) {
	result := &CollectResult{}
	c.logger.Info("starting collection",
		"platform", c.client.Platform(),
		"owner", owner,
		"repo", repo,
		"repoID", repoID,
		"since", since,
	)

	// Update status to Collecting.
	if err := c.store.UpdateCollectionStatus(ctx, &db.CollectionState{
		RepoID:     repoID,
		CoreStatus: string(StatusCollecting),
	}); err != nil {
		// Round-8 burn-down: a cancelled context is a `stop serve`, not a
		// defect. Only the log is suppressed — surrounding behaviour is
		// unchanged and the work is retried on the next cycle.
		if !errors.Is(err, context.Canceled) {
			c.logger.Warn("failed to update collection status", "repo_id", repoID, "error", err)
		}
	}

	// API phases: contributors, issues, PRs, events, messages, repo
	// info, releases, clone stats — all via the staged pipeline, the
	// exact path production serve runs.
	stagedResult, stagedErr := c.collectAndProcess(ctx, repoID, owner, repo, since)
	if stagedResult != nil {
		result = stagedResult
	}
	if stagedErr != nil {
		result.Errors = append(result.Errors, fmt.Errorf("staged collection: %w", stagedErr))
	}

	// Phase 4: Facade — git clone + log for commit data.
	// Runs AFTER API phases so contributor emails can be resolved.
	//
	// The URL is synthesised from the platform id because CollectRepo is
	// handed owner/name, not the stored repo_git (`aveloxis collect` is the
	// one caller). On a deployment whose GitHub is not github.com this names
	// the wrong host — the same class the scheduler's facade (v0.25.38) and
	// scorecard (v0.29.57, scorecardRepoURL) phases fixed by using the row's
	// own URL. Left as is in v0.29.57 and recorded: threading the URL in is
	// part of routing every repository to its forge instance (worklist 44),
	// not a one-site patch.
	gitURL := fmt.Sprintf("https://%s/%s/%s.git",
		PlatformHost(c.client.Platform()), owner, repo)
	if err := c.store.UpdateCollectionStatus(ctx, &db.CollectionState{
		RepoID:       repoID,
		FacadeStatus: string(StatusCollecting),
	}); err != nil {
		// Round-8 burn-down: a cancelled context is a `stop serve`, not a
		// defect. Only the log is suppressed — surrounding behaviour is
		// unchanged and the work is retried on the next cycle.
		if !errors.Is(err, context.Canceled) {
			c.logger.Warn("failed to update facade status", "repo_id", repoID, "error", err)
		}
	}
	facadeResult, err := c.facade.CollectRepo(ctx, repoID, gitURL)
	facadeFailed := err != nil // CollectRepo returns a non-nil empty result alongside its error (item 83 sibling)
	if err != nil {
		result.Errors = append(result.Errors, fmt.Errorf("facade: %w", err))
	} else if facadeResult != nil {
		for _, e := range facadeResult.Errors {
			result.Errors = append(result.Errors, fmt.Errorf("facade: %w", e))
		}
		c.logger.Info("facade complete",
			"commits", facadeResult.Commits,
			"commit_messages", facadeResult.CommitMessages)
	}

	// Phase 5: Commit author resolution (GitHub only).
	if c.client.Platform() == model.PlatformGitHub && c.ghKeys != nil {
		commitResolver := NewCommitResolver(c.store, c.ghKeys, c.ghAPIBase, c.logger).
			WithBareClone(BareClonePath(c.facade.repoDir, repoID))
		resolveResult, resolveErr := commitResolver.ResolveCommits(ctx, repoID, owner, repo)
		if resolveErr != nil {
			result.Errors = append(result.Errors, fmt.Errorf("commit resolution: %w", resolveErr))
		} else if resolveResult != nil {
			c.logger.Info("commit resolution complete",
				"resolved_api", resolveResult.ResolvedAPI,
				"resolved_noreply", resolveResult.ResolvedNoreply,
				"unresolved", resolveResult.Unresolved,
				"unresolved_cached", resolveResult.UnresolvedCached)
		}
	}

	// Update status to Success or Error.
	status := string(StatusSuccess)
	if len(result.Errors) > 0 {
		status = string(StatusError)
	}
	now := time.Now().Format(time.RFC3339)
	facadeStatus := facadeStatusFor(facadeFailed, facadeResult)
	if err := c.store.UpdateCollectionStatus(ctx, &db.CollectionState{
		RepoID:                  repoID,
		CoreStatus:              status,
		CoreDataLastCollected:   &now,
		FacadeStatus:            facadeStatus,
		FacadeDataLastCollected: &now,
	}); err != nil {
		// Round-8 burn-down: a cancelled context is a `stop serve`, not a
		// defect. Only the log is suppressed — surrounding behaviour is
		// unchanged and the work is retried on the next cycle.
		if !errors.Is(err, context.Canceled) {
			c.logger.Warn("failed to update final collection status", "repo_id", repoID, "error", err)
		}
	}

	c.logger.Info("collection complete",
		"platform", c.client.Platform(),
		"owner", owner, "repo", repo,
		"issues", result.Issues,
		"prs", result.PullRequests,
		"messages", result.Messages,
		"events", result.Events,
		"releases", result.Releases,
		"contributors", result.Contributors,
		"errors", len(result.Errors),
	)

	return result, nil
}

// PlatformHost is the ONE host table for a URL synthesised from a platform
// id (github.com, gitlab.com, "unknown" for generic git): the scheduler's
// facade fallback and ScorecardRepoURL both read it (SR-17; the scheduler
// carried a byte-identical copy until round 2 on the 5268977585 fixes).
func PlatformHost(p model.Platform) string {
	switch p {
	case model.PlatformGitHub:
		return "github.com"
	case model.PlatformGitLab:
		return "gitlab.com"
	default:
		return "unknown"
	}
}

// ClientForRepo is the one-shot collection's forge client for a URL, with
// its owner and name. gitlabWebBases is the deployment's GitLab instance
// (platform.GitLabHints of gitlab.base_url; nil when none is configured):
// a GitLab URL off it is refused with platform.ErrGitLabHostNotConfigured
// and never handed the GitLab client (the host guard, summary/77), and
// generic git has no client.
func ClientForRepo(repoURL string, gitlabWebBases []string, ghClient, glClient platform.Client) (platform.Client, string, string, error) {
	parsed, err := platform.ParseRepoURLWithHints(repoURL, gitlabWebBases)
	if err != nil {
		return nil, "", "", err
	}
	if err := platform.GitLabRepoHostCheck(parsed.Platform, repoURL, gitlabWebBases); err != nil {
		return nil, "", "", err
	}
	switch parsed.Platform {
	case model.PlatformGitHub:
		return ghClient, parsed.Owner, parsed.Repo, nil
	case model.PlatformGitLab:
		return glClient, parsed.Owner, parsed.Repo, nil
	default:
		return nil, "", "", fmt.Errorf("unsupported platform for URL: %s", repoURL)
	}
}

// facadeStatusFor is the one-shot collector's facade status: Error when
// CollectRepo returned an error (it returns a non-nil empty result alongside
// it — item 83 sibling, review round 1 F8), when there is no result, or
// when the result carries errors; Success otherwise.
func facadeStatusFor(failed bool, res *FacadeResult) string {
	if failed || res == nil || len(res.Errors) > 0 {
		return string(StatusError)
	}
	return string(StatusSuccess)
}
