// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Package platform defines the abstraction layer that both GitHub and GitLab
// implement. This is the core interface contract that ensures feature parity.
package platform

import (
	"context"
	"errors"
	"iter"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Client is the top-level interface every forge must implement.
// Both GitHub and GitLab provide concrete implementations.
type Client interface {
	// Platform returns the platform identifier.
	Platform() model.Platform

	// ParseRepoURL parses a repository URL into owner and repo name.
	// For GitHub: "https://github.com/owner/repo" -> ("owner", "repo")
	// For GitLab: "https://gitlab.com/group/subgroup/project" -> ("group/subgroup", "project")
	ParseRepoURL(url string) (owner, repo string, err error)

	// OnPermanentRedirect installs a callback invoked by the underlying
	// HTTP client whenever it observes a 301 or 308. Used by the scheduler
	// to detect repo renames (see internal/platform/httpclient.go).
	// Pass nil to clear a previously installed hook.
	OnPermanentRedirect(hook func(from, to string))

	// ListIssuesAndPRs enumerates every issue and PR in the repo updated
	// since the given time, in one call. Replaces two separate iterator
	// loops (ListIssues + ListPullRequests) with a single batch return.
	//
	// Pass zero time for full collection. GitHub's implementation uses
	// GraphQL (issues + pullRequests connections, cursor paginated).
	// GitLab's composes the existing REST iterators. Both produce the
	// same model types the legacy iterators produce, so callers can
	// substitute one for the other without column-level drift.
	ListIssuesAndPRs(ctx context.Context, owner, repo string, since time.Time) (*IssueAndPRBatch, error)

	// SearchUserByEmail looks up a platform user by email address using
	// the platform's user search API. Returns ("", 0, nil) when no user
	// is found — that's a normal outcome, not an error. Used by the
	// scheduler's v0.19.2 search-resolve background task to backfill
	// gh_user_id on contributors with email but no platform identity.
	//
	// On GitHub: GET /search/users?q={email}+in:email&per_page=1.
	// Rate limit: 30 requests/minute/token (separate from the core
	// 5000/hour budget).
	//
	// GitLab implementations may return ("", 0, nil) unconditionally
	// if their search-by-email endpoint is unavailable or unreliable —
	// the caller treats that as "no resolution available" and moves on.
	SearchUserByEmail(ctx context.Context, email string) (login string, userID int64, err error)

	// SearchCommitByAuthorEmail resolves a login by searching for any commit
	// authored with the given email, across the whole platform. Same return
	// contract as SearchUserByEmail: ("", 0, nil) on no hit (including a
	// commit with no linked account, or an input that is not an email); any
	// other non-hit outcome is an error. This catches users whose profile email is private but
	// who authored commits with the address — the load-bearing step of the
	// shared email→identity resolver (summary/12 §5g; bootstrap: ~35% vs
	// ~8-11% for SearchUserByEmail on the same cohort).
	//
	// On GitHub: GET /search/commits?q=author-email:{email} (search budget,
	// 30/min/token — callers must gate/pace).
	//
	// GitLab returns ("", 0, nil) unconditionally: gitlab.com has no
	// author-email commit search and gates email user-search behind admin
	// (verified 2026-06-04), so no public email→identity path exists.
	SearchCommitByAuthorEmail(ctx context.Context, email string) (login string, userID int64, err error)

	// Repo metadata
	RepoCollector
	// Issues and their related data
	IssueCollector
	// Pull requests / merge requests and their related data
	PullRequestCollector
	// Events on issues and PRs/MRs
	EventCollector
	// Comments on issues, PRs/MRs, and reviews
	MessageCollector
	// Releases and tags
	ReleaseCollector
	// Contributors
	ContributorCollector
}

// RepoCollector fetches repository-level metadata.
type RepoCollector interface {
	// FetchRepoInfo returns a point-in-time metadata snapshot.
	FetchRepoInfo(ctx context.Context, owner, repo string) (*model.RepoInfo, error)

	// FetchCloneStats returns the daily clone counts (may require
	// elevated perms) and the distinct cloners of the window those
	// days cover. GitHub returns its 14 daily buckets, and the
	// top-level uniques of that same read — the value the clones
	// window stores, so its dates and its uniques always describe one
	// period; a forge that counts no distinct cloners returns 0.
	// GitLab returns the 30 UTC days ending today from its statistics
	// endpoint, absent days as 0 and UniqueClones nil, and 0 uniques.
	FetchCloneStats(ctx context.Context, owner, repo string) ([]model.RepoClone, int, error)

	// FetchTraffic returns the rest of the repository's traffic in one
	// call: the daily views, the 14-day uniques and weekly buckets of
	// views and clones, and the top paths and referrers (the daily
	// clones stay with FetchCloneStats). SnapshotDate, Windows and Weeks
	// are left for the collector; CloneUniques is left unset — the
	// clones window's uniques come from FetchCloneStats, the read whose
	// buckets date it. On GitHub it reads five /traffic
	// endpoints with the access FetchCloneStats needs; the first failure
	// aborts with an error naming the endpoint, so a 403 still classifies
	// as ClassSkip. GitLab returns (nil, nil) without a request: it has no
	// views, paths, referrers or unique counts, and its clone counts come
	// from FetchCloneStats.
	FetchTraffic(ctx context.Context, owner, repo string) (*model.RepoTraffic, error)
}

// ErrPullRequestsNotListed marks a ListIssuesAndPRs error that came from the
// pull request half, with the issue half COMPLETE and no pull request
// returned: the caller has every issue and lists the pull requests another
// way. An error without it may have cut the issues short, so a batch that
// holds items alongside it is a prefix.
var ErrPullRequestsNotListed = errors.New("pull requests not listed; the issue listing is complete")

// IssueAndPRBatch bundles the result of a unified issue + PR enumeration
// (phase 2 of the REST→GraphQL refactor). Replaces two separate iterator
// calls (ListIssues + ListPullRequests) with a single batch return.
//
// On GitHub: populated by a pair of GraphQL queries (one per connection)
// that eliminate REST's /issues-returns-PRs double-count.
// On GitLab: populated by composing the existing REST iterators — GitLab's
// GraphQL API is too weak on merge_request fields to use here. Parity is
// preserved at the row/column level; the only observable difference is
// the call pattern inside the platform package.
//
// Phase 4 adds IssueComments: per-issue conversation comments delivered
// inline with the issue listing. Each entry carries an IssueRef so the
// staged collector can skip the repo-wide /issues/comments REST call
// when running in full-GraphQL mode. IssueComments is nil when the
// platform implementation doesn't support inline comments (GitLab REST
// composition); callers fall back to the MessageCollector interface in
// that case.
//
// Phase 5 adds IssueLabels and IssueAssignees: per-issue labels and
// assignees delivered inline with the issue listing, keyed by issue
// number so the staged collector can demux them. When non-nil and
// IssueChildMode == "graphql", the staged collector skips the two
// per-issue REST calls (ListIssueLabels / ListIssueAssignees) and
// drains these maps directly into the stagedIssue envelope. Both maps
// are nil on the GitLab REST-composition path; the collector falls
// back to the REST iterators in that case.
type IssueAndPRBatch struct {
	Issues         []model.Issue
	PullRequests   []model.PullRequest
	IssueComments  []MessageWithRef
	IssueLabels    map[int][]model.IssueLabel
	IssueAssignees map[int][]model.IssueAssignee
}

// IssueCollector fetches issues and related entities.
type IssueCollector interface {
	// ListIssues returns all issues updated since the given time.
	// Pass zero time for full collection.
	ListIssues(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[model.Issue, error]

	// ListIssueLabels returns labels for a specific issue.
	ListIssueLabels(ctx context.Context, owner, repo string, issueNumber int) iter.Seq2[model.IssueLabel, error]

	// ListIssueAssignees returns assignees for a specific issue.
	ListIssueAssignees(ctx context.Context, owner, repo string, issueNumber int) iter.Seq2[model.IssueAssignee, error]

	// FetchIssueByNumber fetches a single issue by number for targeted gap filling.
	FetchIssueByNumber(ctx context.Context, owner, repo string, number int) (*model.Issue, error)
}

// PRApprovalLister is a forge client that can list a merge request's
// approvals, where approving is its own act and not a review (GitLab). A
// client that does not implement it has none to list (GitHub: its approvals
// are reviews).
type PRApprovalLister interface {
	// ListPRApprovals returns the WHOLE current set of approvals of one
	// merge request. An empty list with a nil error is a complete answer
	// (no approval stands); any failure is an error, never an empty list,
	// because the caller replaces the stored set with the answer. An answer
	// that names an approver it cannot identify is not the set: the error
	// wraps ErrIncompleteChildSet (0.30.3), which ClassifyError reads as
	// ClassFatal, so a caller checks it with errors.Is BEFORE any class
	// check, leaves the stored set alone and goes on (the client has
	// already logged it).
	ListPRApprovals(ctx context.Context, owner, repo string, prNumber int) ([]model.PullRequestApproval, error)
}

// StagedPR bundles a PullRequest with every child entity the collector
// stages alongside it. Produced by FetchPRBatch, which in one call
// fetches a parent PR plus its labels, assignees, reviewers, reviews,
// commits, files, head/base meta, and head/base repositories, and on
// GitLab its approvals.
//
// Shape mirrors the collector's internal stagedPR envelope so callers
// can hand results straight to the staging writer without re-shaping.
// Pointer fields (MetaHead, MetaBase, RepoHead, RepoBase) may be nil
// when the source is null — typical for merged PRs whose branches
// were deleted.
type StagedPR struct {
	PR        model.PullRequest
	Labels    []model.PullRequestLabel
	Assignees []model.PullRequestAssignee
	Reviewers []model.PullRequestReviewer
	Reviews   []model.PullRequestReview
	Commits   []model.PullRequestCommit
	Files     []model.PullRequestFile
	MetaHead  *model.PullRequestMeta
	MetaBase  *model.PullRequestMeta
	RepoHead  *model.PullRequestRepo
	RepoBase  *model.PullRequestRepo

	// Approvals is the merge request's whole current set of approvals,
	// and ApprovalsRead says it was read in full (0.29.337). The store
	// REPLACES the stored set from it, so the two travel together: a set
	// that was not read (a failed or skipped request, a forge with no
	// approvals, an answer naming an approver with no user id:
	// ErrIncompleteChildSet) leaves ApprovalsRead false and the stored set
	// alone; an empty set that WAS read clears it.
	Approvals     []model.PullRequestApproval
	ApprovalsRead bool

	// Phase 4: inline PR conversation comments delivered by GitHub's
	// GraphQL `PullRequest.comments` connection. Each entry carries a
	// PRRef so the staged collector writes to pull_request_message_ref
	// the same way the REST path does. Nil when the implementation
	// doesn't deliver comments inline (GitLab's REST-composition
	// FetchPRBatch leaves this empty).
	//
	// Inline REVIEW comments (diff-anchored) are NOT delivered here.
	// GitHub's GraphQL `PullRequestReviewComment` type omits the `side`
	// / `startSide` fields the REST schema carries, and deriving them
	// from `line`/`originalLine` is not bijective on context-line
	// comments. Phase 4 keeps the repo-wide REST `/pulls/comments`
	// endpoint running (`MessageCollector.ListReviewComments`) so those
	// columns stay populated with byte-for-byte REST fidelity. Only
	// `/issues/comments` (issue + PR conversation — the larger endpoint)
	// is skipped in full-GraphQL mode.
	Comments []MessageWithRef
}

// PullRequestCollector fetches pull requests / merge requests and related entities.
type PullRequestCollector interface {
	// ListPullRequests returns all PRs/MRs updated since the given time.
	ListPullRequests(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[model.PullRequest, error]

	// ListPRLabels returns labels for a specific PR/MR.
	ListPRLabels(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestLabel, error]

	// ListPRAssignees returns assignees for a specific PR/MR.
	ListPRAssignees(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestAssignee, error]

	// ListPRReviewers returns requested reviewers for a specific PR/MR.
	ListPRReviewers(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestReviewer, error]

	// ListPRReviews returns completed reviews for a specific PR/MR. GitLab
	// has no review object and yields none; its approvals are read through
	// PRApprovalLister.
	ListPRReviews(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestReview, error]

	// ListPRCommits returns commits in a PR/MR.
	ListPRCommits(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestCommit, error]

	// ListPRFiles returns files changed in a PR/MR.
	ListPRFiles(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestFile, error]

	// FetchPRMeta returns head and base metadata for a PR/MR.
	FetchPRMeta(ctx context.Context, owner, repo string, prNumber int) (head, base *model.PullRequestMeta, err error)

	// FetchPRRepos returns fork repo details for a PR's head and base branches.
	// Returns nil for either if the repo data is unavailable (e.g., deleted fork).
	FetchPRRepos(ctx context.Context, owner, repo string, prNumber int) (headRepo, baseRepo *model.PullRequestRepo, err error)

	// FetchPRByNumber fetches a single PR by number for targeted gap filling.
	FetchPRByNumber(ctx context.Context, owner, repo string, number int) (*model.PullRequest, error)

	// FetchPRBatch fetches a batch of PRs by number and returns each one
	// with all its children populated (labels, assignees, reviewers,
	// reviews, commits, files, head/base meta, head/base repo). The
	// implementation may split a large number list into multiple
	// underlying requests; callers pass the full list and receive the
	// flattened result. Replaces the per-PR REST child waterfall with
	// a single GraphQL call per batch on GitHub.
	//
	// Returns an empty slice (no error) for an empty input. PRs that
	// have been deleted or are inaccessible are silently skipped; the
	// returned length may be less than len(numbers).
	FetchPRBatch(ctx context.Context, owner, repo string, numbers []int) ([]StagedPR, error)
}

// EventCollector fetches timeline events on issues and PRs/MRs.
type EventCollector interface {
	// ListRepoEvents streams the repo's issue AND PR events as ONE
	// tagged-union feed. Deliberately a single method: on GitHub both
	// kinds come from the same /issues/events endpoint, and the
	// pre-v0.26.3 two-pass design (ListIssueEvents then ListPREvents,
	// each a full pagination of the SAME URL) self-aliased through the
	// per-URL ETag cache — the second pass got 304 on any repo with no
	// new event in the seconds between passes, and the entire
	// PR-event history was silently dropped (2026-07-09: 209
	// production repos with 50+ PRs and zero PR events). One pass
	// makes the aliasing structurally impossible and halves the cost
	// of the most expensive endpoint on large repos.
	ListRepoEvents(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[RepoEvent, error]
}

// MessageCollector fetches comments/notes.
type MessageCollector interface {
	// ListIssueComments returns comments on issues since the given time.
	ListIssueComments(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[MessageWithRef, error]

	// ListPRComments returns comments on PRs/MRs since the given time.
	ListPRComments(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[MessageWithRef, error]

	// ListReviewComments returns inline review comments since the given time.
	ListReviewComments(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[ReviewCommentWithRef, error]

	// ListCommentsForIssue returns all comments on a single issue. Used by
	// gap fill (to backfill comments on historical issues whose age is
	// outside any since window) and by open-item refresh (as a safety net
	// against prior cycles' repo-wide collectMessages failures).
	ListCommentsForIssue(ctx context.Context, owner, repo string, issueNumber int) iter.Seq2[MessageWithRef, error]

	// ListCommentsForPR returns conversation comments for a single PR/MR.
	// On GitHub this hits the same /issues/{n}/comments endpoint as issue
	// comments (PRs are issues on GitHub); on GitLab it hits
	// /merge_requests/:iid/notes.
	ListCommentsForPR(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[MessageWithRef, error]

	// ListReviewCommentsForPR returns inline (diff-line-anchored) review
	// comments for a single PR/MR. On GitHub: /pulls/{n}/comments. On
	// GitLab: /merge_requests/:iid/discussions filtered to notes with a
	// position (diff anchor).
	ListReviewCommentsForPR(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[ReviewCommentWithRef, error]
}

// ReleaseCollector fetches releases and tags.
type ReleaseCollector interface {
	// ListReleases returns all releases. Falls back to tags if no releases exist.
	ListReleases(ctx context.Context, owner, repo string) iter.Seq2[model.Release, error]
}

// ContributorCollector fetches and enriches contributor profiles.
type ContributorCollector interface {
	// ListContributors returns contributors to the repository.
	ListContributors(ctx context.Context, owner, repo string) iter.Seq2[model.Contributor, error]

	// EnrichContributor fills in profile details for a contributor by login.
	EnrichContributor(ctx context.Context, login string) (*model.Contributor, error)
}

// RepoEvent is one event from a repo-wide event feed, tagged as either
// an issue event or a PR event. Exactly one field is non-nil.
type RepoEvent struct {
	Issue *model.IssueEvent
	PR    *model.PullRequestEvent
}

type MessageWithRef struct {
	Message  model.Message
	IssueRef *model.IssueMessageRef
	PRRef    *model.PullRequestMessageRef
}

// ReviewCommentWithRef pairs a review comment with its message.
type ReviewCommentWithRef struct {
	Message model.Message
	Comment model.ReviewComment
}
