// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"context"
	"fmt"
	"iter"
	"log/slog"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// The GitHub client must implement every platform.Client method; this
// fails the build when the interface grows a method GitHub lacks.
var _ platform.Client = (*Client)(nil)

// Client implements platform.Client for GitHub.
type Client struct {
	http   *platform.HTTPClient
	logger *slog.Logger
	// historyWindowConc bounds per-contributor history-window
	// concurrency (v0.28.3; see SetHistoryWindowConcurrency).
	// Zero = serial.
	historyWindowConc atomic.Int32
}

// New creates a GitHub client. baseURL is typically "https://api.github.com"
// (or a GitHub Enterprise URL).
func New(baseURL string, keys *platform.KeyPool, logger *slog.Logger) *Client {
	return &Client{
		http:   platform.NewHTTPClient(baseURL, keys, logger, platform.AuthGitHub),
		logger: logger,
	}
}

func (c *Client) Platform() model.Platform {
	return model.PlatformGitHub
}

// OnPermanentRedirect forwards to the underlying HTTPClient. See
// platform.HTTPClient.OnPermanentRedirect for semantics.
func (c *Client) OnPermanentRedirect(hook func(from, to string)) {
	c.http.OnPermanentRedirect(hook)
}

// ghUserToRef converts a GitHub user to a model.UserRef for contributor resolution.
func ghUserToRef(u ghUser) model.UserRef {
	return model.UserRef{
		PlatformID: u.ID,
		Login:      u.Login,
		Name:       u.Name,
		Email:      u.Email,
		AvatarURL:  u.AvatarURL,
		URL:        u.HTMLURL,
		NodeID:     u.NodeID,
		Type:       u.Type,
	}
}

// parseTrailingNumber extracts the trailing integer from a URL path.
// e.g., "https://api.github.com/repos/o/r/issues/42" -> 42
func parseTrailingNumber(u string) int {
	if u == "" {
		return 0
	}
	// Find last slash.
	idx := strings.LastIndex(u, "/")
	if idx < 0 || idx >= len(u)-1 {
		return 0
	}
	n := 0
	for _, c := range u[idx+1:] {
		if c < '0' || c > '9' {
			return 0
		}
		n = n*10 + int(c-'0')
	}
	return n
}

func (c *Client) ParseRepoURL(url string) (owner, repo string, err error) {
	parsed, err := platform.ParseRepoURL(url)
	if err != nil {
		return "", "", err
	}
	if parsed.Platform != model.PlatformGitHub {
		return "", "", fmt.Errorf("URL %q is not a GitHub URL", platform.RedactURLUserinfo(url))
	}
	return parsed.Owner, parsed.Repo, nil
}

// --- IssueCollector ---

func (c *Client) ListIssues(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[model.Issue, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	path := fmt.Sprintf("/repos/%s/%s/issues?state=all&sort=updated&direction=desc", owner, repo)
	if !since.IsZero() {
		path += "&since=" + since.UTC().Format(time.RFC3339)
	}

	return func(yield func(model.Issue, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghIssue](ctx, c.http, path) {
			if err != nil {
				yield(model.Issue{}, err)
				return
			}
			// GitHub returns PRs in the issues endpoint; skip them.
			if raw.PullRequest != nil && raw.PullRequest.URL != "" {
				continue
			}
			issue := model.Issue{
				PlatformID:   raw.ID,
				Number:       raw.Number,
				NodeID:       raw.NodeID,
				Title:        raw.Title,
				Body:         raw.Body,
				State:        raw.State,
				URL:          raw.URL,
				HTMLURL:      raw.HTMLURL,
				CreatedAt:    raw.CreatedAt,
				UpdatedAt:    raw.UpdatedAt,
				ClosedAt:     raw.ClosedAt,
				CommentCount: raw.Comments,
				ReporterRef:  ghUserToRef(raw.User),
				Origin: model.DataOrigin{
					ToolSource: "aveloxis",
					DataSource: "GitHub API",
				},
			}
			if !yield(issue, nil) {
				return
			}
		}
	}
}

func (c *Client) ListIssueLabels(ctx context.Context, owner, repo string, issueNumber int) iter.Seq2[model.IssueLabel, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/issues/%d/labels", owner, repo, issueNumber)
	return func(yield func(model.IssueLabel, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghLabel](ctx, c.http, path) {
			if err != nil {
				yield(model.IssueLabel{}, err)
				return
			}
			if !yield(model.IssueLabel{
				PlatformID:  raw.ID,
				NodeID:      raw.NodeID,
				Text:        raw.Name,
				Description: raw.Description,
				Color:       raw.Color,
			}, nil) {
				return
			}
		}
	}
}

func (c *Client) ListIssueAssignees(ctx context.Context, owner, repo string, issueNumber int) iter.Seq2[model.IssueAssignee, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	// Assignees come embedded in the issue response; this endpoint is for
	// explicit per-issue fetching if needed. For bulk collection, we extract
	// assignees during ListIssues and handle them in the collector.
	path := fmt.Sprintf("/repos/%s/%s/issues/%d", owner, repo, issueNumber)
	return func(yield func(model.IssueAssignee, error) bool) {
		var raw ghIssue
		if err := c.http.GetJSON(ctx, path, &raw); err != nil {
			yield(model.IssueAssignee{}, err)
			return
		}
		for _, a := range raw.Assignees {
			if !yield(model.IssueAssignee{
				PlatformSrcID:  a.ID,
				PlatformNodeID: a.NodeID,
				UserRef:        ghUserToRef(a),
			}, nil) {
				return
			}
		}
	}
}

// --- PullRequestCollector ---

func (c *Client) ListPullRequests(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[model.PullRequest, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	path := fmt.Sprintf("/repos/%s/%s/pulls?state=all&sort=updated&direction=desc", owner, repo)

	return func(yield func(model.PullRequest, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghPullRequest](ctx, c.http, path) {
			if err != nil {
				yield(model.PullRequest{}, err)
				return
			}
			if !since.IsZero() && raw.UpdatedAt.Before(since) {
				return // Past our cutoff; stop.
			}
			state := raw.State
			if raw.MergedAt != nil {
				state = "merged"
			}
			pr := model.PullRequest{
				PlatformSrcID:     raw.ID,
				NodeID:            raw.NodeID,
				Number:            raw.Number,
				URL:               raw.URL,
				HTMLURL:           raw.HTMLURL,
				DiffURL:           raw.DiffURL,
				Title:             raw.Title,
				Body:              raw.Body,
				State:             state,
				Locked:            raw.Locked,
				CreatedAt:         raw.CreatedAt,
				UpdatedAt:         raw.UpdatedAt,
				ClosedAt:          raw.ClosedAt,
				MergedAt:          raw.MergedAt,
				MergeCommitSHA:    raw.MergeCommitSHA,
				AuthorAssociation: raw.AuthorAssociation,
				AuthorRef:         ghUserToRef(raw.User),
				Origin: model.DataOrigin{
					ToolSource: "aveloxis",
					DataSource: "GitHub API",
				},
			}
			if !yield(pr, nil) {
				return
			}
		}
	}
}

func (c *Client) ListPRLabels(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestLabel, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/issues/%d/labels", owner, repo, prNumber)
	return func(yield func(model.PullRequestLabel, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghLabel](ctx, c.http, path) {
			if err != nil {
				yield(model.PullRequestLabel{}, err)
				return
			}
			if !yield(model.PullRequestLabel{
				PlatformID:  raw.ID,
				NodeID:      raw.NodeID,
				Name:        raw.Name,
				Description: raw.Description,
				Color:       raw.Color,
				IsDefault:   raw.Default,
			}, nil) {
				return
			}
		}
	}
}

func (c *Client) ListPRAssignees(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestAssignee, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, repo, prNumber)
	return func(yield func(model.PullRequestAssignee, error) bool) {
		var raw ghPullRequest
		if err := c.http.GetJSON(ctx, path, &raw); err != nil {
			yield(model.PullRequestAssignee{}, err)
			return
		}
		for _, a := range raw.Assignees {
			if !yield(model.PullRequestAssignee{
				PlatformSrcID: a.ID,
				UserRef:       ghUserToRef(a),
			}, nil) {
				return
			}
		}
	}
}

func (c *Client) ListPRReviewers(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestReviewer, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/requested_reviewers", owner, repo, prNumber)
	return func(yield func(model.PullRequestReviewer, error) bool) {
		var resp struct {
			Users []ghUser `json:"users"`
		}
		if err := c.http.GetJSON(ctx, path, &resp); err != nil {
			yield(model.PullRequestReviewer{}, err)
			return
		}
		for _, u := range resp.Users {
			if !yield(model.PullRequestReviewer{
				PlatformSrcID: u.ID,
				UserRef:       ghUserToRef(u),
			}, nil) {
				return
			}
		}
	}
}

func (c *Client) ListPRReviews(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestReview, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/reviews", owner, repo, prNumber)
	return func(yield func(model.PullRequestReview, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghReview](ctx, c.http, path) {
			if err != nil {
				yield(model.PullRequestReview{}, err)
				return
			}
			if !yield(model.PullRequestReview{
				PlatformReviewID:  raw.ID,
				NodeID:            raw.NodeID,
				PlatformID:        model.PlatformGitHub,
				State:             raw.State,
				Body:              raw.Body,
				SubmittedAt:       raw.SubmittedAt,
				AuthorAssociation: raw.AuthorAssociation,
				CommitID:          raw.CommitID,
				HTMLURL:           raw.HTMLURL,
				AuthorRef:         ghUserToRef(raw.User),
			}, nil) {
				return
			}
		}
	}
}

func (c *Client) ListPRCommits(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestCommit, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/commits", owner, repo, prNumber)
	return func(yield func(model.PullRequestCommit, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghCommit](ctx, c.http, path) {
			if err != nil {
				yield(model.PullRequestCommit{}, err)
				return
			}
			commit := model.PullRequestCommit{
				SHA:         raw.SHA,
				NodeID:      raw.NodeID,
				Message:     raw.Commit.Message,
				AuthorEmail: raw.Commit.Author.Email,
				Timestamp:   raw.Commit.Author.Date,
			}
			if raw.Author != nil {
				commit.AuthorRef = ghUserToRef(*raw.Author)
			}
			if !yield(commit, nil) {
				return
			}
		}
	}
}

func (c *Client) ListPRFiles(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestFile, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/files", owner, repo, prNumber)
	return func(yield func(model.PullRequestFile, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghFile](ctx, c.http, path) {
			if err != nil {
				yield(model.PullRequestFile{}, err)
				return
			}
			if !yield(model.PullRequestFile{
				Path:      raw.Filename,
				Additions: raw.Additions,
				Deletions: raw.Deletions,
			}, nil) {
				return
			}
		}
	}
}

func (c *Client) FetchPRMeta(ctx context.Context, owner, repo string, prNumber int) (head, base *model.PullRequestMeta, err error) {
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, repo, prNumber)
	var raw ghPullRequest
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, nil, err
	}
	head = &model.PullRequestMeta{
		HeadOrBase: "head",
		AuthorRef:  ghUserToRef(raw.Head.User),
		Label:      raw.Head.Label,
		Ref:        raw.Head.Ref,
		SHA:        raw.Head.SHA,
	}
	base = &model.PullRequestMeta{
		HeadOrBase: "base",
		AuthorRef:  ghUserToRef(raw.Base.User),
		Label:      raw.Base.Label,
		Ref:        raw.Base.Ref,
		SHA:        raw.Base.SHA,
	}
	return head, base, nil
}

// FetchPRRepos returns fork repo details for a PR's head and base branches.
func (c *Client) FetchPRRepos(ctx context.Context, owner, repo string, prNumber int) (headRepo, baseRepo *model.PullRequestRepo, err error) {
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, repo, prNumber)
	var raw ghPullRequest
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, nil, err
	}

	if raw.Head.Repo != nil {
		headRepo = &model.PullRequestRepo{
			HeadOrBase:   "head",
			SrcRepoID:    raw.Head.Repo.ID,
			SrcNodeID:    raw.Head.Repo.NodeID,
			RepoName:     raw.Head.Repo.Name,
			RepoFullName: raw.Head.Repo.FullName,
			Private:      raw.Head.Repo.Private,
			OwnerRef:     ghUserToRef(raw.Head.Repo.Owner), // v0.27.104 — fork-owner identity
			Origin:       model.DataOrigin{DataSource: "GitHub API"},
		}
	}
	if raw.Base.Repo != nil {
		baseRepo = &model.PullRequestRepo{
			HeadOrBase:   "base",
			SrcRepoID:    raw.Base.Repo.ID,
			SrcNodeID:    raw.Base.Repo.NodeID,
			RepoName:     raw.Base.Repo.Name,
			RepoFullName: raw.Base.Repo.FullName,
			Private:      raw.Base.Repo.Private,
			OwnerRef:     ghUserToRef(raw.Base.Repo.Owner), // v0.27.104 — fork-owner identity
			Origin:       model.DataOrigin{DataSource: "GitHub API"},
		}
	}
	return headRepo, baseRepo, nil
}

// --- EventCollector ---

// fetchRepoEvents returns all issue/timeline events from the repo-wide
// /issues/events endpoint. ListRepoEvents is its ONLY consumer — one
// pagination per collection cycle. It must never be iterated twice in
// one cycle: the per-URL ETag cache turns the second pass into a 304
// with zero items (the pre-v0.26.3 silent PR-event loss).
func (c *Client) fetchRepoEvents(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[ghEvent, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	path := fmt.Sprintf("/repos/%s/%s/issues/events", owner, repo)
	return func(yield func(ghEvent, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghEvent](ctx, c.http, path) {
			if err != nil {
				yield(ghEvent{}, err)
				return
			}
			if !since.IsZero() && raw.CreatedAt.Before(since) {
				continue
			}
			if !yield(raw, nil) {
				return
			}
		}
	}
}

// ListRepoEvents streams issue and PR events from ONE pass over the
// repo-wide feed, routing each raw event by its pull_request marker.
// See fetchRepoEvents for why a single pass is load-bearing.
func (c *Client) ListRepoEvents(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[platform.RepoEvent, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	return func(yield func(platform.RepoEvent, error) bool) {
		for raw, err := range c.fetchRepoEvents(ctx, owner, repo, since) {
			if err != nil {
				yield(platform.RepoEvent{}, err)
				return
			}
			if raw.Issue != nil && raw.Issue.PullRequest != nil {
				ev := model.PullRequestEvent{
					PlatformEventID:  raw.ID,
					PlatformID:       model.PlatformGitHub,
					PlatformPRID:     int64(raw.Issue.Number),
					NodeID:           raw.NodeID,
					Action:           raw.Event,
					ActionCommitHash: raw.CommitID,
					CreatedAt:        raw.CreatedAt,
					ActorRef:         ghUserToRef(raw.Actor),
				}
				if !yield(platform.RepoEvent{PR: &ev}, nil) {
					return
				}
				continue
			}
			platIssueID := int64(0)
			if raw.Issue != nil {
				platIssueID = int64(raw.Issue.Number)
			}
			ev := model.IssueEvent{
				PlatformEventID:  raw.ID,
				PlatformID:       model.PlatformGitHub,
				PlatformIssueID:  platIssueID,
				NodeID:           raw.NodeID,
				Action:           raw.Event,
				ActionCommitHash: raw.CommitID,
				CreatedAt:        raw.CreatedAt,
				ActorRef:         ghUserToRef(raw.Actor),
			}
			if !yield(platform.RepoEvent{Issue: &ev}, nil) {
				return
			}
		}
	}
}

// --- MessageCollector ---

func (c *Client) ListIssueComments(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[platform.MessageWithRef, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	path := fmt.Sprintf("/repos/%s/%s/issues/comments?sort=updated&direction=desc", owner, repo)
	if !since.IsZero() {
		path += "&since=" + since.UTC().Format(time.RFC3339)
	}

	return func(yield func(platform.MessageWithRef, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghComment](ctx, c.http, path) {
			if err != nil {
				yield(platform.MessageWithRef{}, err)
				return
			}
			// Determine if this is an issue or PR comment from the html
			// URL's PATH SEGMENTS. v0.27.39: the old substring match on
			// "/pull/" misclassified every comment in a repo literally
			// named "pull" (owner/pull) — PRRef with an issue number →
			// parent lookup fails → comment dropped.
			isPR := urlPathHasSegment(raw.IssueURL, "pull") || urlPathHasSegment(raw.HTMLURL, "pull")

			msg := model.Message{
				PlatformMsgID: raw.ID,
				PlatformID:    model.PlatformGitHub,
				NodeID:        raw.NodeID,
				Text:          raw.Body,
				Timestamp:     raw.CreatedAt,
				AuthorRef:     ghUserToRef(raw.User),
			}

			// Parse issue/PR number from the issue_url or html_url.
			// issue_url looks like: https://api.github.com/repos/owner/repo/issues/42
			// html_url looks like: https://github.com/owner/repo/issues/42 or /pull/42
			parentNumber := parseTrailingNumber(raw.IssueURL)
			if parentNumber == 0 {
				parentNumber = parseTrailingNumber(raw.HTMLURL)
			}

			ref := platform.MessageWithRef{Message: msg}
			if isPR {
				ref.PRRef = &model.PullRequestMessageRef{
					PlatformSrcID:    raw.ID,
					PlatformNodeID:   raw.NodeID,
					PlatformPRNumber: parentNumber,
				}
			} else {
				ref.IssueRef = &model.IssueMessageRef{
					PlatformSrcID:       raw.ID,
					PlatformNodeID:      raw.NodeID,
					PlatformIssueNumber: parentNumber,
				}
			}

			if !yield(ref, nil) {
				return
			}
		}
	}
}

func (c *Client) ListPRComments(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[platform.MessageWithRef, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	// PR comments in GitHub are the same as issue comments.
	// The ListIssueComments method already classifies them.
	// This method exists for the interface; delegate to ListIssueComments
	// and filter to PR-only.
	return func(yield func(platform.MessageWithRef, error) bool) {
		for ref, err := range c.ListIssueComments(ctx, owner, repo, since) {
			if err != nil {
				yield(platform.MessageWithRef{}, err)
				return
			}
			if ref.PRRef != nil {
				if !yield(ref, nil) {
					return
				}
			}
		}
	}
}

// reviewCommentRequestBudget is the request budget the review-comment
// listings step their page size down against (v0.29.72): GitHub's
// documented limit. A package var only so tests can use a millisecond
// budget; TestReviewCommentRequestBudgetIsGitHubsLimit pins the value.
var reviewCommentRequestBudget = platform.GitHubRequestBudget

func (c *Client) ListReviewComments(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[platform.ReviewCommentWithRef, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	// Old review comments are expensive for GitHub to render: a page of
	// 100 can exceed its ~10 s request budget and 502 on every attempt
	// (v0.29.72, the 2026-10-02 stuck-repos review), so this listing
	// steps its page size down rather than failing the whole collection.
	ctx = platform.WithPageSizeStepDown(ctx, reviewCommentRequestBudget)
	path := fmt.Sprintf("/repos/%s/%s/pulls/comments?sort=updated&direction=desc", owner, repo)
	if !since.IsZero() {
		path += "&since=" + since.UTC().Format(time.RFC3339)
	}

	return func(yield func(platform.ReviewCommentWithRef, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghReviewComment](ctx, c.http, path) {
			if err != nil {
				yield(platform.ReviewCommentWithRef{}, err)
				return
			}
			msg := model.Message{
				PlatformMsgID: raw.ID,
				PlatformID:    model.PlatformGitHub,
				NodeID:        raw.NodeID,
				Text:          raw.Body,
				Timestamp:     raw.CreatedAt,
				AuthorRef:     ghUserToRef(raw.User),
			}
			comment := model.ReviewComment{
				PlatformSrcID:     raw.ID,
				PlatformReviewID:  raw.PullRequestReviewID,
				NodeID:            raw.NodeID,
				DiffHunk:          raw.DiffHunk,
				Path:              raw.Path,
				Position:          raw.Position,
				OriginalPosition:  raw.OriginalPosition,
				CommitID:          raw.CommitID,
				OriginalCommitID:  raw.OriginalCommitID,
				Line:              raw.Line,
				OriginalLine:      raw.OriginalLine,
				Side:              raw.Side,
				StartLine:         raw.StartLine,
				OriginalStartLine: raw.OriginalStartLine,
				StartSide:         raw.StartSide,
				AuthorAssociation: raw.AuthorAssociation,
				HTMLURL:           raw.HTMLURL,
				UpdatedAt:         raw.UpdatedAt,
			}
			if !yield(platform.ReviewCommentWithRef{Message: msg, Comment: comment}, nil) {
				return
			}
		}
	}
}

// ListCommentsForIssue returns all comments on a single issue via
// GET /repos/{o}/{r}/issues/{n}/comments. Results carry an IssueRef so the
// downstream processor writes them to aveloxis_data.issue_message_ref.
func (c *Client) ListCommentsForIssue(ctx context.Context, owner, repo string, issueNumber int) iter.Seq2[platform.MessageWithRef, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/issues/%d/comments?sort=created&direction=asc", owner, repo, issueNumber)
	return func(yield func(platform.MessageWithRef, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghComment](ctx, c.http, path) {
			if err != nil {
				yield(platform.MessageWithRef{}, err)
				return
			}
			msg := model.Message{
				PlatformMsgID: raw.ID,
				PlatformID:    model.PlatformGitHub,
				NodeID:        raw.NodeID,
				Text:          raw.Body,
				Timestamp:     raw.CreatedAt,
				AuthorRef:     ghUserToRef(raw.User),
			}
			ref := platform.MessageWithRef{
				Message: msg,
				IssueRef: &model.IssueMessageRef{
					PlatformSrcID:       raw.ID,
					PlatformNodeID:      raw.NodeID,
					PlatformIssueNumber: issueNumber,
				},
			}
			if !yield(ref, nil) {
				return
			}
		}
	}
}

// ListCommentsForPR returns conversation comments for a single PR. On GitHub
// this is the same endpoint as issue comments (PRs ARE issues), but we tag
// the result with PRRef instead of IssueRef so the processor writes to
// aveloxis_data.pull_request_message_ref.
func (c *Client) ListCommentsForPR(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[platform.MessageWithRef, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/repos/%s/%s/issues/%d/comments?sort=created&direction=asc", owner, repo, prNumber)
	return func(yield func(platform.MessageWithRef, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghComment](ctx, c.http, path) {
			if err != nil {
				yield(platform.MessageWithRef{}, err)
				return
			}
			msg := model.Message{
				PlatformMsgID: raw.ID,
				PlatformID:    model.PlatformGitHub,
				NodeID:        raw.NodeID,
				Text:          raw.Body,
				Timestamp:     raw.CreatedAt,
				AuthorRef:     ghUserToRef(raw.User),
			}
			ref := platform.MessageWithRef{
				Message: msg,
				PRRef: &model.PullRequestMessageRef{
					PlatformSrcID:    raw.ID,
					PlatformNodeID:   raw.NodeID,
					PlatformPRNumber: prNumber,
				},
			}
			if !yield(ref, nil) {
				return
			}
		}
	}
}

// ListReviewCommentsForPR returns inline (diff-line-anchored) review comments
// for a single PR via GET /repos/{o}/{r}/pulls/{n}/comments. Distinct from
// ListCommentsForPR which covers the conversation tab.
func (c *Client) ListReviewCommentsForPR(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[platform.ReviewCommentWithRef, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	// The same review-comment objects as the repo-wide listing, so the
	// same page-size step-down (v0.29.72).
	ctx = platform.WithPageSizeStepDown(ctx, reviewCommentRequestBudget)
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/comments?sort=created&direction=asc", owner, repo, prNumber)
	return func(yield func(platform.ReviewCommentWithRef, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghReviewComment](ctx, c.http, path) {
			if err != nil {
				yield(platform.ReviewCommentWithRef{}, err)
				return
			}
			msg := model.Message{
				PlatformMsgID: raw.ID,
				PlatformID:    model.PlatformGitHub,
				NodeID:        raw.NodeID,
				Text:          raw.Body,
				Timestamp:     raw.CreatedAt,
				AuthorRef:     ghUserToRef(raw.User),
			}
			comment := model.ReviewComment{
				PlatformSrcID:     raw.ID,
				PlatformReviewID:  raw.PullRequestReviewID,
				NodeID:            raw.NodeID,
				DiffHunk:          raw.DiffHunk,
				Path:              raw.Path,
				Position:          raw.Position,
				OriginalPosition:  raw.OriginalPosition,
				CommitID:          raw.CommitID,
				OriginalCommitID:  raw.OriginalCommitID,
				Line:              raw.Line,
				OriginalLine:      raw.OriginalLine,
				Side:              raw.Side,
				StartLine:         raw.StartLine,
				OriginalStartLine: raw.OriginalStartLine,
				StartSide:         raw.StartSide,
				AuthorAssociation: raw.AuthorAssociation,
				HTMLURL:           raw.HTMLURL,
				UpdatedAt:         raw.UpdatedAt,
			}
			if !yield(platform.ReviewCommentWithRef{Message: msg, Comment: comment}, nil) {
				return
			}
		}
	}
}

// --- ReleaseCollector ---

// releasesPerPage is smaller than the house 100 because a release carries
// its asset list: on release-heavy repositories a 100-release page exceeds
// GitHub's ~10 s server limit and 504s on every retry (2026-09-23 log
// review, measured live: page 2 took 9.4 s on canonical/charmcraftcache-hub
// and 504ed at 11.2 s on kairos-io/kairos at 100; 4.1 s and 2.8 s at 30 —
// a ~2.5x margin). A repository with fewer than 30 releases still costs
// one request.
const releasesPerPage = 30

func (c *Client) ListReleases(ctx context.Context, owner, repo string) iter.Seq2[model.Release, error] {
	path := fmt.Sprintf("/repos/%s/%s/releases?per_page=%d", owner, repo, releasesPerPage)
	return func(yield func(model.Release, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghRelease](ctx, c.http, path) {
			if err != nil {
				yield(model.Release{}, err)
				return
			}
			if !yield(model.Release{
				ID:           fmt.Sprintf("%d", raw.ID),
				Name:         raw.Name,
				Description:  raw.Body,
				Author:       raw.Author.Login,
				TagName:      raw.TagName,
				URL:          raw.HTMLURL,
				CreatedAt:    raw.CreatedAt,
				PublishedAt:  raw.PublishedAt,
				IsDraft:      raw.Draft,
				IsPrerelease: raw.Prerelease,
				TagOnly:      false,
				// v0.27.103: Origin was never set here, leaving
				// releases.data_source empty on every GitHub release
				// (1.05M production rows — 2026-08-19 fill audit).
				Origin: model.DataOrigin{
					ToolSource: "aveloxis",
					DataSource: "GitHub API",
				},
			}, nil) {
				return
			}
		}
	}
}

// --- ContributorCollector ---

func (c *Client) ListContributors(ctx context.Context, owner, repo string) iter.Seq2[model.Contributor, error] {
	path := fmt.Sprintf("/repos/%s/%s/contributors", owner, repo)
	return func(yield func(model.Contributor, error) bool) {
		for raw, err := range platform.PaginateGitHub[ghContributor](ctx, c.http, path) {
			if err != nil {
				yield(model.Contributor{}, err)
				return
			}
			contrib := model.Contributor{
				Login: raw.Login,
				Identities: []model.ContributorIdentity{{
					Platform:          model.PlatformGitHub,
					UserID:            raw.ID,
					Login:             raw.Login,
					AvatarURL:         raw.AvatarURL,
					URL:               raw.HTMLURL,
					NodeID:            raw.NodeID,
					Type:              raw.Type,
					IsAdmin:           raw.SiteAdmin,
					GravatarID:        raw.GravatarID,
					FollowersURL:      raw.FollowersURL,
					FollowingURL:      raw.FollowingURL,
					GistsURL:          raw.GistsURL,
					StarredURL:        raw.StarredURL,
					SubscriptionsURL:  raw.SubscriptionsURL,
					OrganizationsURL:  raw.OrganizationsURL,
					ReposURL:          raw.ReposURL,
					EventsURL:         raw.EventsURL,
					ReceivedEventsURL: raw.ReceivedEventsURL,
				}},
			}
			if !yield(contrib, nil) {
				return
			}
		}
	}
}

func (c *Client) EnrichContributor(ctx context.Context, login string) (*model.Contributor, error) {
	path := fmt.Sprintf("/users/%s", login)
	var raw ghUser
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, err
	}
	var createdAt time.Time
	if raw.CreatedAt != "" {
		createdAt, _ = time.Parse(time.RFC3339, raw.CreatedAt)
	}
	// Set canonical email from the public email if it's a real address
	// (not a GitHub noreply), so no second GET /users/{login} pass is
	// needed (the old ResolveEmailsToCanonical, removed in v0.29.68).
	var canonical string
	if raw.Email != "" && !strings.Contains(strings.ToLower(raw.Email), "noreply") {
		canonical = raw.Email
	}

	return &model.Contributor{
		Login:     raw.Login,
		Email:     raw.Email,
		FullName:  raw.Name,
		Company:   raw.Company,
		Location:  raw.Location,
		Canonical: canonical,
		CreatedAt: createdAt,
		Identities: []model.ContributorIdentity{{
			Platform:          model.PlatformGitHub,
			UserID:            raw.ID,
			Login:             raw.Login,
			Name:              raw.Name,
			Email:             raw.Email,
			AvatarURL:         raw.AvatarURL,
			URL:               raw.HTMLURL,
			NodeID:            raw.NodeID,
			Type:              raw.Type,
			IsAdmin:           raw.SiteAdmin,
			GravatarID:        raw.GravatarID,
			FollowersURL:      raw.FollowersURL,
			FollowingURL:      raw.FollowingURL,
			GistsURL:          raw.GistsURL,
			StarredURL:        raw.StarredURL,
			SubscriptionsURL:  raw.SubscriptionsURL,
			OrganizationsURL:  raw.OrganizationsURL,
			ReposURL:          raw.ReposURL,
			EventsURL:         raw.EventsURL,
			ReceivedEventsURL: raw.ReceivedEventsURL,
		}},
	}, nil
}

// --- RepoCollector ---

func (c *Client) FetchRepoInfo(ctx context.Context, owner, repo string) (*model.RepoInfo, error) {
	// Use GraphQL to get complete repo metadata in one call.
	// The REST API doesn't return PR/issue/commit counts, community profile files,
	// or separate open/closed/merged PR counts. Matches Augur's GraphQL approach.
	// v0.27.37 (summary/18 Phase 1d): routed through the shared
	// HTTPClient.GraphQL — timeout, retry, key rotation/accounting,
	// Fix C read-retries, and errors-array classification all apply.
	// The bespoke graphqlRequest this replaced ran on the timeout-less
	// default HTTP client, had NO `errors` field on its envelope, and
	// decoded 200-with-errors responses ({"data":{"repository":null},
	// "errors":[...]}) into an ALL-ZERO RepoInfo — which Phase 0 then
	// stored, rotating the previous good snapshot to history and
	// disarming gap detection (metadata==0 → no gap).
	query := repoInfoGraphQL(owner, repo)
	var result struct {
		Repository *graphQLRepo `json:"repository"`
	}
	if err := c.http.GraphQL(ctx, query, nil, &result); err != nil {
		// Fall back to REST API if GraphQL fails.
		return c.fetchRepoInfoREST(ctx, owner, repo)
	}
	if result.Repository == nil || result.Repository.NameWithOwner == "" {
		// Null/empty repository with a 200 (SAML gate, partial outage
		// with only per-path errors) — a zeroed snapshot must never be
		// stored. REST is the honest source here.
		return c.fetchRepoInfoREST(ctx, owner, repo)
	}

	r := *result.Repository
	license := ""
	if r.LicenseInfo != nil {
		license = r.LicenseInfo.Name
	}
	defaultBranch := ""
	commitCount := 0
	if r.DefaultBranchRef != nil {
		defaultBranch = r.DefaultBranchRef.Name
		commitCount = r.DefaultBranchRef.Target.History.TotalCount
	}

	codeOfConduct := ""
	if r.CodeOfConduct != nil {
		codeOfConduct = r.CodeOfConduct.Name
	}

	// v0.23.0: description + primary language + language breakdown.
	primaryLang := ""
	if r.PrimaryLanguage != nil {
		primaryLang = r.PrimaryLanguage.Name
	}
	var languages map[string]int
	if r.Languages != nil && len(r.Languages.Edges) > 0 {
		languages = make(map[string]int, len(r.Languages.Edges))
		for _, e := range r.Languages.Edges {
			if e.Node.Name != "" {
				languages[e.Node.Name] = e.Size
			}
		}
	}

	forkParent := ""
	if r.Parent != nil {
		forkParent = r.Parent.NameWithOwner
	}

	topics := make([]string, 0, len(r.RepositoryTopics.Nodes))
	for _, n := range r.RepositoryTopics.Nodes {
		if n.Topic.Name != "" {
			topics = append(topics, n.Topic.Name)
		}
	}

	return &model.RepoInfo{
		FullName:          r.NameWithOwner,
		PlatformRepoID:    model.ForgeIDString(r.DatabaseID), // v0.27.102
		Private:           r.IsPrivate,                       // 0.29.140
		CreatedAt:         r.CreatedAt,                       // v0.27.104
		Keywords:          strings.Join(topics, ","),         // v0.27.104 — comma-joined topics
		LastUpdated:       r.UpdatedAt,
		IssuesEnabled:     r.HasIssuesEnabled,
		WikiEnabled:       r.HasWikiEnabled,
		PagesEnabled:      false, // GraphQL doesn't expose this
		PRsEnabled:        true,
		IsFork:            r.IsFork,
		ForkParent:        forkParent,
		ForkCount:         r.ForkCount,
		StarCount:         r.StargazerCount,
		WatcherCount:      r.Watchers.TotalCount,
		OpenIssues:        r.OpenIssues.TotalCount,
		CommitCount:       commitCount,
		IssuesCount:       r.TotalIssues.TotalCount,
		IssuesClosed:      r.ClosedIssues.TotalCount,
		PRCount:           r.TotalPRs.TotalCount,
		PRsOpen:           r.OpenPRs.TotalCount,
		PRsClosed:         r.ClosedPRs.TotalCount,
		PRsMerged:         r.MergedPRs.TotalCount,
		DefaultBranch:     defaultBranch,
		License:           license,
		Description:       r.Description,
		PrimaryLanguage:   primaryLang,
		Languages:         languages,
		ChangelogFile:     filePresent(r.Changelog),
		ContributingFile:  filePresent(r.Contributing),
		LicenseFile:       license,
		CodeOfConductFile: codeOfConduct,
		SecurityIssueFile: filePresent(r.SecurityPolicy),
		Status:            statusStr(r.IsArchived, r.IsDisabled),
		Origin: model.DataOrigin{
			ToolSource: "aveloxis",
			DataSource: "GitHub GraphQL",
		},
	}, nil
}

// fetchRepoInfoREST is the fallback if GraphQL fails.
func (c *Client) fetchRepoInfoREST(ctx context.Context, owner, repo string) (*model.RepoInfo, error) {
	path := fmt.Sprintf("/repos/%s/%s", owner, repo)
	var raw ghRepoInfo
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, err
	}
	license := ""
	if raw.License != nil {
		license = raw.License.Name
	}
	// v0.23.0: GitHub REST does not return a language breakdown on
	// /repos/{o}/{r}; the dedicated /repos/{o}/{r}/languages endpoint
	// does, but spending another rate-limit unit on the fallback path
	// is not worth it when GraphQL is the steady-state route. Operators
	// who hit GraphQL outages get top-1 only; full breakdown returns
	// when GraphQL recovers.
	languages := map[string]int{}
	if raw.Language != "" {
		languages[raw.Language] = 1 // sentinel — real bytes via GraphQL
	}
	restForkParent := ""
	if raw.Parent != nil {
		restForkParent = raw.Parent.FullName
	}
	return &model.RepoInfo{
		FullName:        raw.FullName,
		PlatformRepoID:  model.ForgeIDString(raw.ID), // v0.27.102
		Private:         raw.Private,                 // 0.29.140
		CreatedAt:       raw.CreatedAt,               // v0.27.104
		Keywords:        strings.Join(raw.Topics, ","),
		LastUpdated:     raw.UpdatedAt,
		IssuesEnabled:   raw.HasIssues,
		WikiEnabled:     raw.HasWiki,
		PagesEnabled:    raw.HasPages,
		PRsEnabled:      true,
		IsFork:          raw.Fork,
		ForkParent:      restForkParent,
		ForkCount:       raw.ForksCount,
		StarCount:       raw.StargazersCount,
		WatcherCount:    raw.SubscribersCount,
		OpenIssues:      raw.OpenIssuesCount,
		DefaultBranch:   raw.DefaultBranch,
		License:         license,
		Description:     raw.Description,
		PrimaryLanguage: raw.Language,
		Languages:       languages,
		// v0.27.103: the REST fallback dropped `archived` — Status was
		// never set, so staged.go's `info.Status == "Archived"` read
		// false on every GraphQL→REST fallback and repos.repo_archived
		// went silently false (the 2026-08-19 fill audit, Workstream A).
		Status: statusStr(raw.Archived, raw.Disabled),
		Origin: model.DataOrigin{
			ToolSource: "aveloxis",
			DataSource: model.DataSourceGitHubREST,
		},
	}, nil
}

// repoInfoGraphQL builds the GraphQL query for complete repo metadata.
// v0.23.0: extended to select description + primaryLanguage + top-10
// languages by SIZE so repos.repo_description, repos.primary_language,
// and repos.languages get populated on every Phase 0 cycle.
func repoInfoGraphQL(owner, repo string) string {
	return fmt.Sprintf(`{
  repository(owner: "%s", name: "%s") {
    nameWithOwner
    databaseId
    createdAt
    updatedAt
    description
    hasIssuesEnabled
    hasWikiEnabled
    isArchived
    isDisabled
    isPrivate
    isFork
    parent { nameWithOwner }
    forkCount
    stargazerCount
    watchers { totalCount }
    openIssues: issues(states: OPEN) { totalCount }
    totalIssues: issues { totalCount }
    closedIssues: issues(states: CLOSED) { totalCount }
    openPRs: pullRequests(states: OPEN) { totalCount }
    totalPRs: pullRequests { totalCount }
    closedPRs: pullRequests(states: CLOSED) { totalCount }
    mergedPRs: pullRequests(states: MERGED) { totalCount }
    defaultBranchRef {
      name
      target {
        ... on Commit {
          history { totalCount }
        }
      }
    }
    licenseInfo { name spdxId }
    primaryLanguage { name }
    repositoryTopics(first: 20) { nodes { topic { name } } }
    languages(first: 10, orderBy: {field: SIZE, direction: DESC}) {
      edges {
        size
        node { name }
      }
    }
    codeOfConduct { name }
    contributing: object(expression: "HEAD:CONTRIBUTING.md") { ... on Blob { text } }
    changelog: object(expression: "HEAD:CHANGELOG.md") { ... on Blob { text } }
    securityPolicy: object(expression: "HEAD:SECURITY.md") { ... on Blob { text } }
  }
}`, owner, repo)
}

type graphQLRepo struct {
	NameWithOwner    string    `json:"nameWithOwner"` // v0.25.32 — canonical owner/name for the case self-heal
	DatabaseID       int64     `json:"databaseId"`    // v0.27.102 — rename-proof numeric identity
	CreatedAt        time.Time `json:"createdAt"`     // v0.27.104 — repos.created_at
	UpdatedAt        time.Time `json:"updatedAt"`
	RepositoryTopics struct {
		Nodes nodes[struct {
			Topic struct {
				Name string `json:"name"`
			} `json:"topic"`
		}] `json:"nodes"`
	} `json:"repositoryTopics"` // v0.27.104 — repo_info.keywords
	HasIssuesEnabled bool `json:"hasIssuesEnabled"`
	HasWikiEnabled   bool `json:"hasWikiEnabled"`
	IsArchived       bool `json:"isArchived"`
	IsDisabled       bool `json:"isDisabled"`
	IsPrivate        bool `json:"isPrivate"` // 0.29.140
	IsFork           bool `json:"isFork"`    // v0.27.78 — fork capture
	Parent           *struct {
		NameWithOwner string `json:"nameWithOwner"`
	} `json:"parent"`
	ForkCount      int `json:"forkCount"`
	StargazerCount int `json:"stargazerCount"`
	Watchers       struct {
		TotalCount int `json:"totalCount"`
	} `json:"watchers"`
	OpenIssues struct {
		TotalCount int `json:"totalCount"`
	} `json:"openIssues"`
	TotalIssues struct {
		TotalCount int `json:"totalCount"`
	} `json:"totalIssues"`
	ClosedIssues struct {
		TotalCount int `json:"totalCount"`
	} `json:"closedIssues"`
	OpenPRs struct {
		TotalCount int `json:"totalCount"`
	} `json:"openPRs"`
	TotalPRs struct {
		TotalCount int `json:"totalCount"`
	} `json:"totalPRs"`
	ClosedPRs struct {
		TotalCount int `json:"totalCount"`
	} `json:"closedPRs"`
	MergedPRs struct {
		TotalCount int `json:"totalCount"`
	} `json:"mergedPRs"`
	DefaultBranchRef *struct {
		Name   string `json:"name"`
		Target struct {
			History struct {
				TotalCount int `json:"totalCount"`
			} `json:"history"`
		} `json:"target"`
	} `json:"defaultBranchRef"`
	LicenseInfo *struct {
		Name   string `json:"name"`
		SpdxId string `json:"spdxId"`
	} `json:"licenseInfo"`
	CodeOfConduct *struct {
		Name string `json:"name"`
	} `json:"codeOfConduct"`
	Contributing *struct {
		Text string `json:"text"`
	} `json:"contributing"`
	Changelog *struct {
		Text string `json:"text"`
	} `json:"changelog"`
	SecurityPolicy *struct {
		Text string `json:"text"`
	} `json:"securityPolicy"`
	// v0.23.0: description + language breakdown.
	Description     string `json:"description"`
	PrimaryLanguage *struct {
		Name string `json:"name"`
	} `json:"primaryLanguage"`
	Languages *struct {
		Edges []struct {
			Size int `json:"size"`
			Node struct {
				Name string `json:"name"`
			} `json:"node"`
		} `json:"edges"`
	} `json:"languages"`
}

func filePresent(obj *struct {
	Text string `json:"text"`
}) string {
	if obj != nil {
		return "present"
	}
	return ""
}

func statusStr(archived, disabled bool) string {
	if disabled {
		return "Disabled"
	}
	if archived {
		return "Archived"
	}
	return "Active"
}

// githubTrafficSource is the data_source of the traffic rows, as the
// other GitHub readers write it.
const githubTrafficSource = "GitHub API"

func (c *Client) FetchCloneStats(ctx context.Context, owner, repo string) ([]model.RepoClone, int, error) {
	path := fmt.Sprintf("/repos/%s/%s/traffic/clones", owner, repo)
	var raw ghCloneTraffic
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, 0, err
	}

	clones := make([]model.RepoClone, len(raw.Clones))
	for i, c := range raw.Clones {
		clones[i] = model.RepoClone{
			Timestamp:    c.Timestamp,
			TotalClones:  c.Count,
			UniqueClones: &c.Uniques,
			Origin:       model.DataOrigin{DataSource: githubTrafficSource},
		}
	}
	// The top-level uniques of this same read: the clones window's
	// distinct cloners. Reading it here, beside the buckets that date
	// that window, keeps its dates and its uniques on one period.
	return clones, raw.Uniques, nil
}

// FetchTraffic makes the five traffic reads other than the daily clones
// (see platform.RepoCollector.FetchTraffic) and maps what GitHub
// returns, every bucket kept, zeros included. Weekly counts are not
// kept: a week's total is the sum of its daily rows. The first failure
// stops the call, and the error names the endpoint and wraps the cause,
// so ClassifyError still sees the 403 (ClassSkip) or the exhausted 5xx
// retries (ClassTransient).
func (c *Client) FetchTraffic(ctx context.Context, owner, repo string) (*model.RepoTraffic, error) {
	var (
		viewsDay   ghViewTraffic
		viewsWeek  ghViewTraffic
		clonesWeek ghCloneTraffic
		paths      []ghTrafficPath
		referrers  []ghTrafficReferrer
	)
	reads := []struct {
		endpoint string
		dest     any
	}{
		{"views?per=day", &viewsDay},
		{"views?per=week", &viewsWeek},
		{"clones?per=week", &clonesWeek},
		{"popular/paths", &paths},
		{"popular/referrers", &referrers},
	}
	for _, r := range reads {
		path := fmt.Sprintf("/repos/%s/%s/traffic/%s", owner, repo, r.endpoint)
		if err := c.http.GetJSON(ctx, path, r.dest); err != nil {
			return nil, fmt.Errorf("traffic %s: %w", r.endpoint, err)
		}
	}

	t := &model.RepoTraffic{
		Views:        make([]model.RepoView, len(viewsDay.Views)),
		ViewUniques:  viewsDay.Uniques,
		Origin:       model.DataOrigin{DataSource: githubTrafficSource},
		WeeklyViews:  trafficWeeks(model.TrafficKindViews, viewsWeek.Views),
		WeeklyClones: trafficWeeks(model.TrafficKindClones, clonesWeek.Clones),
		Paths:        make([]model.RepoTrafficPath, len(paths)),
		Referrers:    make([]model.RepoTrafficReferrer, len(referrers)),
	}
	for i, b := range viewsDay.Views {
		t.Views[i] = model.RepoView{
			Timestamp:   b.Timestamp,
			TotalViews:  b.Count,
			UniqueViews: b.Uniques,
			Origin:      model.DataOrigin{DataSource: githubTrafficSource},
		}
	}
	for i, p := range paths {
		t.Paths[i] = model.RepoTrafficPath{
			Path:        p.Path,
			Title:       p.Title,
			TotalViews:  p.Count,
			UniqueViews: p.Uniques,
		}
	}
	for i, r := range referrers {
		t.Referrers[i] = model.RepoTrafficReferrer{
			Referrer:    r.Referrer,
			TotalViews:  r.Count,
			UniqueViews: r.Uniques,
		}
	}
	return t, nil
}

// trafficWeeks maps every weekly bucket of one kind, partial weeks
// included; the collector keeps only the complete ones.
func trafficWeeks(kind model.TrafficKind, buckets []ghTrafficBucket) []model.RepoTrafficWeek {
	weeks := make([]model.RepoTrafficWeek, len(buckets))
	for i, b := range buckets {
		weeks[i] = model.RepoTrafficWeek{
			Kind:      kind,
			WeekStart: b.Timestamp,
			Uniques:   b.Uniques,
		}
	}
	return weeks
}

// FetchIssueByNumber fetches a single issue by number for targeted gap filling.
func (c *Client) FetchIssueByNumber(ctx context.Context, owner, repo string, number int) (*model.Issue, error) {
	path := fmt.Sprintf("/repos/%s/%s/issues/%d", owner, repo, number)
	var raw ghIssue
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, err
	}
	// GitHub returns PRs via the issues endpoint — check and reject.
	// Wraps platform.ErrWrongEntityKind so gap-fill loops classify this
	// as ClassSkip (routine: the number space is shared) rather than
	// ClassFatal. Before v0.18.0 this was a raw fmt.Errorf and aborted
	// gap fills mid-stream on the first PR encountered.
	if raw.PullRequest != nil && raw.PullRequest.URL != "" {
		return nil, fmt.Errorf("issue %d: %w", number, platform.ErrWrongEntityKind)
	}
	issue := &model.Issue{
		PlatformID:   raw.ID,
		Number:       raw.Number,
		NodeID:       raw.NodeID,
		Title:        raw.Title,
		Body:         raw.Body,
		State:        raw.State,
		URL:          raw.URL,
		HTMLURL:      raw.HTMLURL,
		CreatedAt:    raw.CreatedAt,
		UpdatedAt:    raw.UpdatedAt,
		ClosedAt:     raw.ClosedAt,
		CommentCount: raw.Comments,
		ReporterRef:  ghUserToRef(raw.User),
		Origin: model.DataOrigin{
			ToolSource: "aveloxis",
			DataSource: "GitHub API (gap fill)",
		},
	}
	return issue, nil
}

// FetchPRByNumber fetches a single pull request by number for targeted gap filling.
func (c *Client) FetchPRByNumber(ctx context.Context, owner, repo string, number int) (*model.PullRequest, error) {
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d", owner, repo, number)
	var raw ghPullRequest
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, err
	}
	state := raw.State
	if raw.MergedAt != nil {
		state = "merged"
	}
	pr := &model.PullRequest{
		PlatformSrcID:     raw.ID,
		Number:            raw.Number,
		NodeID:            raw.NodeID,
		Title:             raw.Title,
		Body:              raw.Body,
		State:             state,
		URL:               raw.URL,
		HTMLURL:           raw.HTMLURL,
		DiffURL:           raw.DiffURL,
		Locked:            raw.Locked,
		CreatedAt:         raw.CreatedAt,
		UpdatedAt:         raw.UpdatedAt,
		ClosedAt:          raw.ClosedAt,
		MergedAt:          raw.MergedAt,
		MergeCommitSHA:    raw.MergeCommitSHA,
		AuthorRef:         ghUserToRef(raw.User),
		AuthorAssociation: raw.AuthorAssociation,
		Origin: model.DataOrigin{
			ToolSource: "aveloxis",
			DataSource: "GitHub API (gap fill)",
		},
	}
	return pr, nil
}

// urlPathHasSegment reports whether the URL's path contains the exact
// segment (e.g. the "pull" in /owner/repo/pull/123 — but NOT a repo
// named "pull" at /owner/pull/issues/5, where "pull" is the repo-name
// segment, position 2). GitHub html URLs are /{owner}/{repo}/{kind}/...
// so the kind is always the THIRD path segment.
func urlPathHasSegment(rawURL, segment string) bool {
	u, err := url.Parse(rawURL)
	if err != nil {
		return false
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	return len(parts) >= 3 && parts[2] == segment
}

// ForgetRepoETags drops every cached ETag under /repos/{owner}/{repo}/ —
// the scheduler's hook for a FAILED job, so the retry re-reads the
// listing pages instead of being answered 304 from a walk whose results
// were never stored (pass 30, v0.28.18). Every page of a walk lives in
// that namespace: the platform paginator rebases GitHub's
// /repositories/{id}/ Link-header continuations onto it (pass 34).
func (c *Client) ForgetRepoETags(owner, repo string) int {
	return c.http.ForgetETagsWithPrefix(fmt.Sprintf("/repos/%s/%s/", owner, repo))
}
