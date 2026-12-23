// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// The GitLab client must implement every platform.Client method; this
// fails the build when the interface grows a method GitLab lacks.
var _ platform.Client = (*Client)(nil)

// The approvals read is reached through a type assertion (the interface is
// optional), so a drifted signature would be silence, not a build error.
var _ platform.PRApprovalLister = (*Client)(nil)

// Client implements platform.Client for GitLab (API v4).
// Supports both gitlab.com and self-hosted instances.
type Client struct {
	http   *platform.HTTPClient
	logger *slog.Logger
	// webHints: the instance's web base derived from the API base by the
	// one rule (platform.GitLabWebBaseForAPI), for ParseRepoURL; nil when
	// the base names no instance (0.29.101 — a host-only hint split an
	// instance's path prefix off as the owner).
	webHints []string
	// userRefCache: username → glUserRefCacheEntry (v0.27.122) — see
	// lookupGLUserRef. Zero value is ready to use.
	userRefCache sync.Map
	// now reads the clock for the collection day of FetchCloneStats
	// when the response carries no readable Date header; nil means
	// time.Now. Tests set it to pin the day.
	now func() time.Time
}

// New creates a GitLab client. baseURL should be like "https://gitlab.com/api/v4".
func New(baseURL string, keys *platform.KeyPool, logger *slog.Logger) *Client {
	return &Client{
		http:     platform.NewHTTPClient(baseURL, keys, logger, platform.AuthGitLab),
		logger:   logger,
		webHints: platform.GitLabHints(baseURL),
	}
}

func (c *Client) Platform() model.Platform {
	return model.PlatformGitLab
}

// OnPermanentRedirect forwards to the underlying HTTPClient. See
// platform.HTTPClient.OnPermanentRedirect for semantics.
func (c *Client) OnPermanentRedirect(hook func(from, to string)) {
	c.http.OnPermanentRedirect(hook)
}

func (c *Client) ParseRepoURL(rawURL string) (owner, repo string, err error) {
	parsed, err := platform.ParseRepoURLWithHints(rawURL, c.webHints)
	if err != nil {
		return "", "", err
	}
	if parsed.Platform != model.PlatformGitLab {
		return "", "", fmt.Errorf("URL %q is not a GitLab URL", platform.RedactURLUserinfo(rawURL))
	}
	return parsed.Owner, parsed.Repo, nil
}

// glUserToRef converts a GitLab user to a model.UserRef for contributor resolution.
func glUserToRef(u glUser) model.UserRef {
	email := u.Email
	if email == "" {
		email = u.PublicEmail
	}
	return model.UserRef{
		PlatformID: u.ID,
		Login:      u.Username,
		Name:       u.Name,
		Email:      email,
		AvatarURL:  u.AvatarURL,
		URL:        u.WebURL,
	}
}

// projectPath returns the URL-encoded full path for GitLab API calls.
// e.g. "group/subgroup" + "project" -> "group%2Fsubgroup%2Fproject"
func projectPath(owner, repo string) string {
	return url.PathEscape(owner + "/" + repo)
}

// --- IssueCollector ---

func (c *Client) ListIssues(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[model.Issue, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/issues?scope=all&sort=desc&order_by=updated_at", pp)
	if !since.IsZero() {
		path += "&updated_after=" + since.UTC().Format(time.RFC3339)
	}

	return func(yield func(model.Issue, error) bool) {
		for raw, err := range platform.PaginateGitLab[glIssue](ctx, c.http, path) {
			if err != nil {
				yield(model.Issue{}, err)
				return
			}
			// GitLab state "opened" -> normalized "open"
			state := raw.State
			if state == "opened" {
				state = "open"
			}
			issue := model.Issue{
				PlatformID:   raw.ID,
				Number:       raw.IID,
				Title:        raw.Title,
				Body:         raw.Description,
				State:        state,
				HTMLURL:      raw.WebURL,
				CreatedAt:    raw.CreatedAt,
				UpdatedAt:    raw.UpdatedAt,
				ClosedAt:     raw.ClosedAt,
				CommentCount: raw.UserNotesCount,
				ReporterRef:  glUserToRef(raw.Author),
				Origin: model.DataOrigin{
					ToolSource: "aveloxis",
					DataSource: "GitLab API",
				},
			}
			if raw.ClosedBy != nil {
				issue.ClosedByRef = glUserToRef(*raw.ClosedBy)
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
	// GitLab embeds label names in the issue response but not full label objects.
	// Fetch the issue to get label names, then look up full details.
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/issues/%d", pp, issueNumber)

	return func(yield func(model.IssueLabel, error) bool) {
		var raw glIssue
		if err := c.http.GetJSON(ctx, path, &raw); err != nil {
			yield(model.IssueLabel{}, err)
			return
		}
		for _, name := range raw.Labels {
			if !yield(model.IssueLabel{
				Text: name,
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
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/issues/%d", pp, issueNumber)

	return func(yield func(model.IssueAssignee, error) bool) {
		var raw glIssue
		if err := c.http.GetJSON(ctx, path, &raw); err != nil {
			yield(model.IssueAssignee{}, err)
			return
		}
		for _, a := range raw.Assignees {
			if !yield(model.IssueAssignee{
				PlatformSrcID: a.ID,
				UserRef:       glUserToRef(a),
			}, nil) {
				return
			}
		}
	}
}

// --- PullRequestCollector (GitLab Merge Requests) ---

func (c *Client) ListPullRequests(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[model.PullRequest, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests?scope=all&sort=desc&order_by=updated_at", pp)
	if !since.IsZero() {
		path += "&updated_after=" + since.UTC().Format(time.RFC3339)
	}

	return func(yield func(model.PullRequest, error) bool) {
		for raw, err := range platform.PaginateGitLab[glMergeRequest](ctx, c.http, path) {
			if err != nil {
				yield(model.PullRequest{}, err)
				return
			}
			// Normalize GitLab state to match model.
			state := raw.State
			if state == "opened" {
				state = "open"
			}

			mergeCommit := raw.MergeCommitSHA
			if mergeCommit == "" {
				mergeCommit = raw.SquashCommitSHA
			}

			pr := model.PullRequest{
				PlatformSrcID:  raw.ID,
				Number:         raw.IID,
				HTMLURL:        raw.WebURL,
				DiffURL:        raw.WebURL + ".diff",
				Title:          raw.Title,
				Body:           raw.Description,
				State:          state,
				Locked:         state == "locked",
				CreatedAt:      raw.CreatedAt,
				UpdatedAt:      raw.UpdatedAt,
				ClosedAt:       raw.ClosedAt,
				MergedAt:       raw.MergedAt,
				MergeCommitSHA: mergeCommit,
				AuthorRef:      glUserToRef(raw.Author),
				Origin: model.DataOrigin{
					ToolSource: "aveloxis",
					DataSource: "GitLab API",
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
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d", pp, prNumber)

	return func(yield func(model.PullRequestLabel, error) bool) {
		var raw glMergeRequest
		if err := c.http.GetJSON(ctx, path, &raw); err != nil {
			yield(model.PullRequestLabel{}, err)
			return
		}
		for _, l := range mrLabels(raw) {
			if !yield(l, nil) {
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
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d", pp, prNumber)

	return func(yield func(model.PullRequestAssignee, error) bool) {
		var raw glMergeRequest
		if err := c.http.GetJSON(ctx, path, &raw); err != nil {
			yield(model.PullRequestAssignee{}, err)
			return
		}
		for _, a := range mrAssignees(raw) {
			if !yield(a, nil) {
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
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d", pp, prNumber)

	return func(yield func(model.PullRequestReviewer, error) bool) {
		var raw glMergeRequest
		if err := c.http.GetJSON(ctx, path, &raw); err != nil {
			yield(model.PullRequestReviewer{}, err)
			return
		}
		for _, r := range mrReviewers(raw) {
			if !yield(r, nil) {
				return
			}
		}
	}
}

// ListPRReviews yields nothing: GitLab has no review object. Its approvals
// were returned here as reviews until 0.29.337, with the approval entry's
// `id` as the review id; the entry has no id, so every one was 0 and the
// reviews table's unique key kept one per merge request. They are read by
// ListPRApprovals and stored as approvals.
func (c *Client) ListPRReviews(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestReview, error] {
	return func(func(model.PullRequestReview, error) bool) {}
}

// ListPRApprovals returns the merge request's whole current set of
// approvals (platform.PRApprovalLister). The endpoint answers every
// approver in one response, so there is no paging: an empty `approved_by`
// is a complete answer, and a failed request is the error.
//
// An answer that names a member with no positive user id (a null entry, a
// null user, an id of 0) is NOT the set (0.30.3): the store cannot write
// that member (SR-6), and replacing the stored set with the members that
// could be read would delete the unreadable one's stored row on no
// evidence that anyone withdrew. It returns no approvals and an error
// wrapping platform.ErrIncompleteChildSet, after one WARN with the
// project, the merge request and the two counts; the callers leave the
// stored set as it is and go on. Not a transient error: GitLab answering
// this way on every cycle must not fail the merge request's batch on every
// cycle.
func (c *Client) ListPRApprovals(ctx context.Context, owner, repo string, prNumber int) ([]model.PullRequestApproval, error) {
	// A per-item child read as a truth set: never conditional (pass 31,
	// v0.28.18).
	ctx = platform.WithoutETag(ctx)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d/approvals", projectPath(owner, repo), prNumber)
	// A pointer, so "the list is not in the answer" is told from "the list
	// is empty". Only the second is an answer: the caller replaces the
	// stored approvals with it, and a 200 of another shape (a proxy's
	// page, an error object, a null) must not read as "nobody approves".
	var resp *struct {
		ApprovedBy *[]glMRApproval `json:"approved_by"`
	}
	if err := c.http.GetJSON(ctx, path, &resp); err != nil {
		return nil, err
	}
	if resp == nil || resp.ApprovedBy == nil {
		return nil, fmt.Errorf("%w: the approvals answer of merge request %d carries no approved_by list", platform.ErrTransient, prNumber)
	}
	out := make([]model.PullRequestApproval, 0, len(*resp.ApprovedBy))
	unidentified := 0
	for _, a := range *resp.ApprovedBy {
		if a.User.ID <= 0 {
			unidentified++
			continue
		}
		out = append(out, model.PullRequestApproval{
			PlatformID:             c.Platform(),
			ApproverPlatformUserID: a.User.ID,
			ApproverRef:            glUserToRef(a.User),
			ApprovedAt:             a.ApprovedAt,
			Origin:                 model.DataOrigin{ToolSource: "aveloxis", DataSource: "GitLab API (approvals)"},
		})
	}
	if unidentified > 0 {
		c.logger.Warn("merge request approvals not replaced: GitLab's answer names approvers with no user id, so it is not the whole set; the stored approvals stay as they are",
			"project", owner+"/"+repo, "merge_request", prNumber, "unidentified", unidentified, "identified", len(out))
		return nil, fmt.Errorf("%w: the approvals answer of merge request %d names %d approver(s) with no user id", platform.ErrIncompleteChildSet, prNumber, unidentified)
	}
	return out, nil
}

func (c *Client) ListPRCommits(ctx context.Context, owner, repo string, prNumber int) iter.Seq2[model.PullRequestCommit, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d/commits", pp, prNumber)

	return func(yield func(model.PullRequestCommit, error) bool) {
		for raw, err := range platform.PaginateGitLab[glCommit](ctx, c.http, path) {
			if err != nil {
				yield(model.PullRequestCommit{}, err)
				return
			}
			if !yield(model.PullRequestCommit{
				SHA:         raw.ID,
				Message:     raw.Message,
				AuthorEmail: raw.AuthorEmail,
				Timestamp:   raw.AuthoredDate,
			}, nil) {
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
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d/diffs", pp, prNumber)

	return func(yield func(model.PullRequestFile, error) bool) {
		for raw, err := range platform.PaginateGitLab[glDiff](ctx, c.http, path) {
			if err != nil {
				yield(model.PullRequestFile{}, err)
				return
			}
			// GitLab doesn't provide addition/deletion counts per file in the diffs endpoint.
			// Count from the diff text as an approximation.
			adds, dels := countDiffLines(raw.Diff)
			filePath := raw.NewPath
			if raw.DeletedFile {
				filePath = raw.OldPath
			}
			if !yield(model.PullRequestFile{
				Path:      filePath,
				Additions: adds,
				Deletions: dels,
			}, nil) {
				return
			}
		}
	}
}

func (c *Client) FetchPRMeta(ctx context.Context, owner, repo string, prNumber int) (head, base *model.PullRequestMeta, err error) {
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d", pp, prNumber)
	var raw glMergeRequest
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, nil, err
	}

	head, base = mrMeta(raw)
	return head, base, nil
}

// FetchPRRepos returns fork repo details for a merge request's source and target projects.
func (c *Client) FetchPRRepos(ctx context.Context, owner, repo string, prNumber int) (headRepo, baseRepo *model.PullRequestRepo, err error) {
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d", pp, prNumber)
	var raw glMergeRequest
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, nil, err
	}

	headRepo, baseRepo = c.mrRepos(ctx, raw)
	return headRepo, baseRepo, nil
}

// fetchGLProjectAsRepo fetches a GitLab project and converts it to a PullRequestRepo.
func (c *Client) fetchGLProjectAsRepo(ctx context.Context, projectID int64, headOrBase string) *model.PullRequestRepo {
	path := fmt.Sprintf("/projects/%d", projectID)
	var proj struct {
		ID                int64  `json:"id"`
		Name              string `json:"name"`
		PathWithNamespace string `json:"path_with_namespace"`
		Visibility        string `json:"visibility"` // "public", "internal", "private"
		// v0.27.121 (Copilot round 13, suppressed — verified LIVE
		// against gitlab.com): the project payload's top-level `owner`
		// is effectively NEVER present for fleet collection (absent
		// even on user-namespace projects unless the caller IS the
		// owner/admin), so the v0.27.109 owner-object-only branch was
		// dead code and GitLab pr_cntrb_id parity was decorative. The
		// working route: namespace.kind == "user" guarantees the
		// namespace PATH is a username; one /users?username= lookup
		// yields the REAL numeric GitLab user ID → the userID>0
		// deterministic-PlatformUUID resolver path. GROUP namespaces
		// deliberately stay UNRESOLVED (a group is an org, not a
		// person; a login-only ref would cross-match the GLOBAL
		// cntrb_login table — the v0.27.109 rule stands). Honest NULL
		// beats fabricated attribution (v0.26.5). The owner-object
		// branch stays as a free fast path for the rare
		// authenticated-as-owner case.
		Owner     *glUser `json:"owner"`
		Namespace struct {
			Path string `json:"path"`
			Kind string `json:"kind"` // "user" or "group"
		} `json:"namespace"`
	}
	if err := c.http.GetJSON(ctx, path, &proj); err != nil {
		return nil
	}
	out := &model.PullRequestRepo{
		HeadOrBase:   headOrBase,
		SrcRepoID:    proj.ID,
		RepoName:     proj.Name,
		RepoFullName: proj.PathWithNamespace,
		Private:      proj.Visibility == "private",
		Origin:       model.DataOrigin{DataSource: "GitLab API"},
	}
	switch {
	case proj.Owner != nil:
		// glUserToRef carries the numeric GitLab user ID — the userID>0
		// resolver path with a deterministic PlatformUUID.
		out.OwnerRef = glUserToRef(*proj.Owner)
	case proj.Namespace.Kind == "user" && proj.Namespace.Path != "":
		if ref, ok := c.lookupGLUserRef(ctx, proj.Namespace.Path); ok {
			out.OwnerRef = ref
		}
	}
	return out
}

// glUserRefCacheEntry caches one username resolution, including
// negative results (ok=false) — an unknown username stays unknown for
// the client's lifetime, and re-asking per MR would waste the same
// call it caches.
type glUserRefCacheEntry struct {
	ref model.UserRef
	ok  bool
}

// lookupGLUserRef resolves a username to a UserRef carrying the REAL
// numeric GitLab user ID via /users?username= (the EnrichContributor
// endpoint). Returns ok=false on lookup failure or no match — the
// caller leaves the ref honestly empty rather than minting a
// login-only ref (never fabricate identity).
//
// v0.27.122 (Copilot round 14, suppressed): results are CACHED at
// client scope, negatives included — FetchPRRepos runs per merge
// request and every MR shares the same target-project owner, so an
// uncached lookup issued dozens-to-hundreds of identical /users calls
// per listing page. The key space is project OWNERS (small); the
// sync.Map is safe under the concurrent worker pool. Transient
// lookup ERRORS are deliberately NOT cached (only definitive
// no-match/empty results are) so an API hiccup doesn't pin a user as
// unknown for the client's lifetime.
func (c *Client) lookupGLUserRef(ctx context.Context, username string) (model.UserRef, bool) {
	// Round-22 (v0.27.141): cold misses COALESCE. The old
	// load-fetch-store sequence let every concurrent first
	// encounter of a username issue its own /users request — the
	// exact burst the cache exists to prevent. LoadOrStore parks
	// all concurrent callers on ONE flight's sync.Once; the
	// error rule is retained by DELETING the entry on a failed
	// flight (this flight's waiters share the miss, the NEXT
	// caller retries fresh — errors are still never cached).
	fl, _ := c.userRefCache.LoadOrStore(username, &glUserRefFlight{})
	flight := fl.(*glUserRefFlight)
	// v0.27.150 (round 29): test seam at the flight-join boundary —
	// the coalescing proof needs every concurrent caller PAST
	// LoadOrStore (joined to the one flight) before the flight's
	// fetch completes; a pre-call signal could not distinguish
	// coalescing from latecomers riding the warm cache. nil in
	// production.
	if glUserRefFlightJoinedHook != nil {
		glUserRefFlightJoinedHook(username)
	}
	flight.once.Do(func() {
		path := fmt.Sprintf("/users?username=%s", url.QueryEscape(username))
		var users []glUser
		if err := c.http.GetJSON(ctx, path, &users); err != nil {
			flight.failed = true
			c.userRefCache.Delete(username)
			return
		}
		if len(users) > 0 {
			flight.entry = glUserRefCacheEntry{ref: glUserToRef(users[0]), ok: true}
		}
	})
	if flight.failed {
		return model.UserRef{}, false // transient — not cached
	}
	return flight.entry.ref, flight.entry.ok
}

// glUserRefFlightJoinedHook fires after a caller joins a flight
// (post-LoadOrStore, pre-once.Do). Test-only seam — see the round-29
// note in lookupGLUserRef; always nil in production.
var glUserRefFlightJoinedHook func(username string)

// glUserRefFlight is one coalesced lookup: the first goroutine to
// LoadOrStore it runs the fetch inside once; everyone else waits on
// the same once and reads the shared result.
type glUserRefFlight struct {
	once   sync.Once
	entry  glUserRefCacheEntry
	failed bool
}

// --- EventCollector ---

// ListRepoEvents reads the project's activity feed ONCE and yields its
// issue and merge request events (fetchProjectEvents has the rules).
func (c *Client) ListRepoEvents(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[platform.RepoEvent, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	return func(yield func(platform.RepoEvent, error) bool) {
		for raw, err := range c.fetchProjectEvents(ctx, owner, repo, since) {
			if err != nil {
				yield(platform.RepoEvent{}, err)
				return
			}
			var ev platform.RepoEvent
			switch projectEventKind(raw.TargetType) {
			case projectEventOfIssue:
				e := c.issueEventOf(raw)
				ev.Issue = &e
			case projectEventOfMergeRequest:
				e := c.prEventOf(raw)
				ev.PR = &e
			default:
				continue
			}
			if !yield(ev, nil) {
				return
			}
		}
	}
}

// What a project event is an event of, judged from its target type.
const (
	projectEventOfNeither = iota
	projectEventOfIssue
	projectEventOfMergeRequest
)

// projectEventKind sorts a feed entry by its target type. An issue's event
// has the target "Issue" or, when the issue was changed through GitLab's
// work-item path, "WorkItem" (the number is the issue's either way).
// Everything else in the feed is not an issue or merge request event:
// comments ("Note", "DiffNote", "DiscussionNote") are collected as
// messages, and pushes, wiki edits and milestones are project activity.
func projectEventKind(targetType string) int {
	switch targetType {
	case "Issue", "WorkItem":
		return projectEventOfIssue
	case "MergeRequest":
		return projectEventOfMergeRequest
	}
	return projectEventOfNeither
}

// projectEventAction is the action stored for a feed entry: the feed's own
// name, except a merge. GitLab names a merge "accepted"; every reader of
// pull_request_events counts merges by 'merged', GitHub's name, so that is
// what is stored (one name for one act on both forges).
func projectEventAction(actionName string) string {
	if actionName == "accepted" {
		return "merged"
	}
	return actionName
}

var projectEventOrigin = model.DataOrigin{ToolSource: "aveloxis", DataSource: "GitLab API (project events)"}

func (c *Client) issueEventOf(raw glProjectEvent) model.IssueEvent {
	return model.IssueEvent{
		PlatformEventID: raw.ID,
		PlatformID:      c.Platform(),
		PlatformIssueID: raw.TargetIID,
		Action:          projectEventAction(raw.ActionName),
		CreatedAt:       raw.CreatedAt,
		ActorRef:        glUserToRef(raw.Author),
		Origin:          projectEventOrigin,
	}
}

func (c *Client) prEventOf(raw glProjectEvent) model.PullRequestEvent {
	return model.PullRequestEvent{
		PlatformEventID: raw.ID,
		PlatformID:      c.Platform(),
		PlatformPRID:    raw.TargetIID,
		Action:          projectEventAction(raw.ActionName),
		CreatedAt:       raw.CreatedAt,
		ActorRef:        glUserToRef(raw.Author),
		Origin:          projectEventOrigin,
	}
}

// projectEventsOffsetLimit is the item offset at which gitlab.com stops
// offering a next page on the events feed (read there on 2026-12-17, at
// three page sizes: the page that STARTS at item 10,000 names no successor,
// the one before it does; pages 150 and 200 still answer entries). A walk
// whose last page starts at or past it may have more behind it; one whose
// last page starts before it is complete, since the feed would have named
// the next. What this cannot tell: a feed that ends on that very page
// (10,001 to 10,100 entries at 100 a page) warns though it was read whole;
// on a server with a higher limit, or none, every complete walk longer
// than this warns the same way; a server with a lower limit is not
// detected.
const projectEventsOffsetLimit = 10000

// fetchProjectEvents walks the project's activity feed once and yields the
// entries at or after since (all of them for a zero since). Read on
// gitlab.com, 2026-12-17:
//
//   - The feed is read UNFILTERED. `target_type=issue` answers only events
//     whose target is an "Issue"; an issue closed through the work-item
//     path is an event on a "WorkItem", and no filter value names those.
//     The callers judge the target type (projectEventKind).
//   - `after=YYYY-MM-DD` EXCLUDES the day it names, judged in the server's
//     time zone. Asking with since's own day, as this did, skipped the rest
//     of that day on every incremental collection. It asks two days back,
//     which covers any zone, and keeps what is at or after since itself.
//   - The feed is ordered by event id, not by time, so an entry older than
//     since does not end the walk.
//   - The feed offers no next page past an item offset
//     (projectEventsOffsetLimit), and a walk that ends there ends exactly
//     as a complete one does. The walk STOPS there and says so: one
//     warning with the oldest entry it reached. It does not read on past
//     the limit: the limit is on an offset, the feed's only window is a
//     day, and its order is by id, so any way past it has to assume how
//     those relate (a walk in date windows looped without end on a server
//     that judges days differently, and lost entries without a word where
//     id order is not time order). The pages come back short, so the limit
//     is known by where the last page started (platform.WithPageObserver),
//     not by a count of entries.
//
// What that leaves out: on a first collection, a project with more feed
// entries than the limit keeps only its newest ones (comments and pushes
// are in the feed too and count against it); an incremental collection
// loses entries only when more than the limit arrived since two days
// before the last one.
//
// Decided (operator, 2026-12-17, after three review rounds of the date
// windows): stop and warn. Failing the listing at the limit instead
// (Copilot's review of PR #270) is not chosen: the limit is structural, so
// a first or full collection of a project with more entries than it would
// fail on every cycle, never advance last_collected, and keep the job's
// other data from counting as collected; the warning names the repository
// and the oldest entry reached.
//
// The feed carries what GitLab records as project activity: opened (a
// reopen is named "opened" too), closed, a merge (named "accepted"),
// approved, comments, pushes. Label, assignee and milestone changes are
// per-item resource events, which are not collected.
func (c *Client) fetchProjectEvents(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[glProjectEvent, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	path := fmt.Sprintf("/projects/%s/events?sort=desc", projectPath(owner, repo))
	after := "none (a full listing)" // what the warning says was asked for
	if !since.IsZero() {
		after = since.UTC().AddDate(0, 0, -2).Format(time.DateOnly)
		path += "&after=" + after
	}
	return func(yield func(glProjectEvent, error) bool) {
		lastPageStart, entries := 0, 0
		var oldest time.Time
		walk := platform.WithPageObserver(ctx, func(page string) { lastPageStart = platform.PageStartOffset(page) })
		for raw, err := range platform.PaginateGitLab[glProjectEvent](walk, c.http, path) {
			if err != nil {
				yield(glProjectEvent{}, err)
				return
			}
			entries++
			if !raw.CreatedAt.IsZero() && (oldest.IsZero() || raw.CreatedAt.Before(oldest)) {
				oldest = raw.CreatedAt
			}
			if !since.IsZero() && raw.CreatedAt.Before(since) {
				continue
			}
			if !yield(raw, nil) {
				return
			}
		}
		// The walk ended with no error and no next page. Past the feed's
		// offset limit that is not the end of the feed.
		if projectEventsWalkHitLimit(lastPageStart) {
			reachedBack := "nothing dated was served"
			if !oldest.IsZero() {
				reachedBack = oldest.UTC().Format(time.RFC3339)
			}
			c.logger.Warn("GitLab's events feed serves no more than its offset limit in one listing, and this walk ended at it: entries older than the oldest one reached, if the feed holds any, were not listed",
				"owner", owner, "repo", repo, "oldest_entry_reached", reachedBack, "entries_served", entries,
				"feed_offset_limit", projectEventsOffsetLimit, "after_sent", after)
		}
	}
}

// projectEventsWalkHitLimit reports whether a walk of the events feed whose
// last page started at the item offset lastPageStart ended at the feed's
// offset limit, and so may have left entries unlisted.
func projectEventsWalkHitLimit(lastPageStart int) bool {
	return lastPageStart >= projectEventsOffsetLimit
}

// --- MessageCollector ---

func (c *Client) ListIssueComments(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[platform.MessageWithRef, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	pp := projectPath(owner, repo)

	// GitLab doesn't have a bulk notes endpoint across all issues.
	// We iterate issues and fetch their notes.
	issuesPath := fmt.Sprintf("/projects/%s/issues?scope=all&sort=desc&order_by=updated_at", pp)
	if !since.IsZero() {
		issuesPath += "&updated_after=" + since.UTC().Format(time.RFC3339)
	}

	// The whole walk bypasses the ETag cache. The issue/MR listing is a
	// DRIVER, byte-identical to the URL the listing phase walked minutes
	// earlier in this cycle — a conditional read is answered 304 from that
	// walk's ETag and yields NOTHING (pass 30, the v0.26.3 two-pass alias
	// on the GitLab side). The per-item notes/discussions pages are
	// created-ascending with no since: a new note lands on the LAST page
	// while page 1 stays byte-stable, so its cached ETag would 304 and end
	// the walk before page 2 (pass 31 — any item past 100 notes never
	// gained a note again). The driver's updated_after already proved the
	// item changed; the conditional read saved nothing.
	ctx = platform.WithoutETag(ctx)
	return func(yield func(platform.MessageWithRef, error) bool) {
		for issue, err := range platform.PaginateGitLab[glIssue](ctx, c.http, issuesPath) {
			if err != nil {
				yield(platform.MessageWithRef{}, err)
				return
			}
			if issue.UserNotesCount == 0 {
				continue
			}
			noteP := fmt.Sprintf("/projects/%s/issues/%d/notes?sort=asc", pp, issue.IID)
			for note, err := range platform.PaginateGitLab[glNote](ctx, c.http, noteP) {
				if err != nil {
					// One item's pages can 404/403 on their own (deleted or
					// hidden between the driver page and this read); ending the
					// whole walk here would drop every LATER item's notes this
					// cycle, and updated_after never lists them again (pass 32).
					// A later page that says the item is gone truncates its
					// listing (0.30.3) and is the same case (ItemGoneMidListing).
					if platform.ClassifyError(err) == platform.ClassSkip || platform.ItemGoneMidListing(err) {
						c.logger.Info("skipping one item's notes — gone or forbidden", "owner", owner, "repo", repo, "error", err)
						break
					}
					yield(platform.MessageWithRef{}, err)
					return
				}
				if note.System {
					continue // Skip system notes: GitLab's record of a change, not a comment. They are not collected.
				}
				msg := model.Message{
					PlatformMsgID: note.ID,
					PlatformID:    model.PlatformGitLab,
					Text:          note.Body,
					Timestamp:     note.CreatedAt,
					AuthorRef:     glUserToRef(note.Author),
				}
				ref := platform.MessageWithRef{
					Message: msg,
					IssueRef: &model.IssueMessageRef{
						PlatformSrcID: note.ID,
						// v0.27.37 (summary/18 Phase 1b): the parent
						// NUMBER is what the processor resolves by —
						// without it every comment was silently
						// skipped ("no way to resolve parent").
						PlatformIssueNumber: int(issue.IID),
					},
				}
				if !yield(ref, nil) {
					return
				}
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
	pp := projectPath(owner, repo)
	mrsPath := fmt.Sprintf("/projects/%s/merge_requests?scope=all&sort=desc&order_by=updated_at", pp)
	if !since.IsZero() {
		mrsPath += "&updated_after=" + since.UTC().Format(time.RFC3339)
	}

	// The whole walk bypasses the ETag cache. The issue/MR listing is a
	// DRIVER, byte-identical to the URL the listing phase walked minutes
	// earlier in this cycle — a conditional read is answered 304 from that
	// walk's ETag and yields NOTHING (pass 30, the v0.26.3 two-pass alias
	// on the GitLab side). The per-item notes/discussions pages are
	// created-ascending with no since: a new note lands on the LAST page
	// while page 1 stays byte-stable, so its cached ETag would 304 and end
	// the walk before page 2 (pass 31 — any item past 100 notes never
	// gained a note again). The driver's updated_after already proved the
	// item changed; the conditional read saved nothing.
	ctx = platform.WithoutETag(ctx)
	return func(yield func(platform.MessageWithRef, error) bool) {
		for mr, err := range platform.PaginateGitLab[glMergeRequest](ctx, c.http, mrsPath) {
			if err != nil {
				yield(platform.MessageWithRef{}, err)
				return
			}
			if mr.UserNotesCount == 0 {
				continue
			}
			noteP := fmt.Sprintf("/projects/%s/merge_requests/%d/notes?sort=asc", pp, mr.IID)
			for note, err := range platform.PaginateGitLab[glNote](ctx, c.http, noteP) {
				if err != nil {
					// One item's pages can 404/403 on their own (deleted or
					// hidden between the driver page and this read); ending the
					// whole walk here would drop every LATER item's notes this
					// cycle, and updated_after never lists them again (pass 32).
					// A later page that says the item is gone truncates its
					// listing (0.30.3) and is the same case (ItemGoneMidListing).
					if platform.ClassifyError(err) == platform.ClassSkip || platform.ItemGoneMidListing(err) {
						c.logger.Info("skipping one item's notes — gone or forbidden", "owner", owner, "repo", repo, "error", err)
						break
					}
					yield(platform.MessageWithRef{}, err)
					return
				}
				if note.System || note.Position != nil {
					// System notes are events; diff-positioned notes are
					// review comments (ListReviewComments) — the two kinds
					// stay disjoint, as GitHub's /issues/comments vs
					// /pulls/comments are.
					continue
				}
				msg := model.Message{
					PlatformMsgID: note.ID,
					PlatformID:    model.PlatformGitLab,
					Text:          note.Body,
					Timestamp:     note.CreatedAt,
					AuthorRef:     glUserToRef(note.Author),
				}
				ref := platform.MessageWithRef{
					Message: msg,
					PRRef: &model.PullRequestMessageRef{
						PlatformSrcID: note.ID,
						// v0.27.37 (Phase 1b): see the issue-notes twin.
						PlatformPRNumber: int(mr.IID),
					},
				}
				if !yield(ref, nil) {
					return
				}
			}
		}
	}
}

func (c *Client) ListReviewComments(ctx context.Context, owner, repo string, since time.Time) iter.Seq2[platform.ReviewCommentWithRef, error] {
	if since.IsZero() {
		// A full-snapshot listing is a truth set (the gap filler's set-diff,
		// a force-full recollect): never a 304 — the cache would answer a
		// repeat walk in one process with "nothing new" (v0.28.18).
		ctx = platform.WithoutETag(ctx)
	}
	pp := projectPath(owner, repo)
	mrsPath := fmt.Sprintf("/projects/%s/merge_requests?scope=all&sort=desc&order_by=updated_at", pp)
	if !since.IsZero() {
		mrsPath += "&updated_after=" + since.UTC().Format(time.RFC3339)
	}

	// The whole walk bypasses the ETag cache. The issue/MR listing is a
	// DRIVER, byte-identical to the URL the listing phase walked minutes
	// earlier in this cycle — a conditional read is answered 304 from that
	// walk's ETag and yields NOTHING (pass 30, the v0.26.3 two-pass alias
	// on the GitLab side). The per-item notes/discussions pages are
	// created-ascending with no since: a new note lands on the LAST page
	// while page 1 stays byte-stable, so its cached ETag would 304 and end
	// the walk before page 2 (pass 31 — any item past 100 notes never
	// gained a note again). The driver's updated_after already proved the
	// item changed; the conditional read saved nothing.
	ctx = platform.WithoutETag(ctx)
	return func(yield func(platform.ReviewCommentWithRef, error) bool) {
		for mr, err := range platform.PaginateGitLab[glMergeRequest](ctx, c.http, mrsPath) {
			if err != nil {
				yield(platform.ReviewCommentWithRef{}, err)
				return
			}
			discPath := fmt.Sprintf("/projects/%s/merge_requests/%d/discussions", pp, mr.IID)
			for disc, err := range platform.PaginateGitLab[glDiscussion](ctx, c.http, discPath) {
				if err != nil {
					// One item's pages can 404/403 on their own (deleted or
					// hidden between the driver page and this read); ending the
					// whole walk here would drop every LATER item's notes this
					// cycle, and updated_after never lists them again (pass 32).
					// A later page that says the item is gone truncates its
					// listing (0.30.3) and is the same case (ItemGoneMidListing).
					if platform.ClassifyError(err) == platform.ClassSkip || platform.ItemGoneMidListing(err) {
						c.logger.Info("skipping one item's notes — gone or forbidden", "owner", owner, "repo", repo, "error", err)
						break
					}
					yield(platform.ReviewCommentWithRef{}, err)
					return
				}
				for _, note := range disc.Notes {
					if note.System || note.Position == nil {
						continue // skip non-diff notes and system notes
					}
					pos := note.Position
					side := "RIGHT"
					if pos.OldLine != nil && pos.NewLine == nil {
						side = "LEFT"
					}
					var line, origLine, startLine, origStartLine *int
					line = pos.NewLine
					origLine = pos.OldLine
					if pos.LineRange != nil {
						startLine = pos.LineRange.Start.NewLine
						origStartLine = pos.LineRange.Start.OldLine
					}
					msg := model.Message{
						PlatformMsgID: note.ID,
						PlatformID:    model.PlatformGitLab,
						Text:          note.Body,
						Timestamp:     note.CreatedAt,
						AuthorRef:     glUserToRef(note.Author),
					}
					comment := model.ReviewComment{
						PlatformSrcID:     note.ID,
						Path:              pos.NewPath,
						CommitID:          pos.HeadSHA,
						OriginalCommitID:  pos.BaseSHA,
						Line:              line,
						OriginalLine:      origLine,
						Side:              side,
						StartLine:         startLine,
						OriginalStartLine: origStartLine,
						HTMLURL:           "", // GitLab notes don't have direct URLs in the API
						UpdatedAt:         note.UpdatedAt,
					}
					if !yield(platform.ReviewCommentWithRef{Message: msg, Comment: comment}, nil) {
						return
					}
				}
			}
		}
	}
}

// ListCommentsForIssue returns all user notes on a single GitLab issue via
// GET /projects/:id/issues/:iid/notes. System notes (timeline events like
// "assigned to bob") are filtered out — those are captured through the
// separate events pipeline, and including them here would double-count.
func (c *Client) ListCommentsForIssue(ctx context.Context, owner, repo string, issueIID int) iter.Seq2[platform.MessageWithRef, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/issues/%d/notes?sort=asc", pp, issueIID)
	return func(yield func(platform.MessageWithRef, error) bool) {
		for note, err := range platform.PaginateGitLab[glNote](ctx, c.http, path) {
			if err != nil {
				yield(platform.MessageWithRef{}, err)
				return
			}
			if note.System {
				continue
			}
			msg := model.Message{
				PlatformMsgID: note.ID,
				PlatformID:    model.PlatformGitLab,
				Text:          note.Body,
				Timestamp:     note.CreatedAt,
				AuthorRef:     glUserToRef(note.Author),
			}
			ref := platform.MessageWithRef{
				Message: msg,
				IssueRef: &model.IssueMessageRef{
					PlatformSrcID:       note.ID,
					PlatformIssueNumber: issueIID,
				},
			}
			if !yield(ref, nil) {
				return
			}
		}
	}
}

// ListCommentsForPR returns conversation notes on a single merge request via
// GET /projects/:id/merge_requests/:iid/notes. System notes are skipped (see
// ListCommentsForIssue for rationale).
// System notes and diff-positioned notes (review comments — see
// ListReviewCommentsForPR) are skipped, so the two kinds stay disjoint.
func (c *Client) ListCommentsForPR(ctx context.Context, owner, repo string, mrIID int) iter.Seq2[platform.MessageWithRef, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d/notes?sort=asc", pp, mrIID)
	return func(yield func(platform.MessageWithRef, error) bool) {
		for note, err := range platform.PaginateGitLab[glNote](ctx, c.http, path) {
			if err != nil {
				yield(platform.MessageWithRef{}, err)
				return
			}
			if note.System || note.Position != nil { // diff notes are review comments (ListReviewCommentsForPR)
				continue
			}
			msg := model.Message{
				PlatformMsgID: note.ID,
				PlatformID:    model.PlatformGitLab,
				Text:          note.Body,
				Timestamp:     note.CreatedAt,
				AuthorRef:     glUserToRef(note.Author),
			}
			ref := platform.MessageWithRef{
				Message: msg,
				PRRef: &model.PullRequestMessageRef{
					PlatformSrcID:    note.ID,
					PlatformPRNumber: mrIID,
				},
			}
			if !yield(ref, nil) {
				return
			}
		}
	}
}

// ListReviewCommentsForPR returns inline (diff-line-anchored) review comments
// for a single merge request via GET /projects/:id/merge_requests/:iid/discussions,
// filtered to notes that carry a `position` (those are diff-anchored; notes
// without a position are conversation comments that belong in ListCommentsForPR).
func (c *Client) ListReviewCommentsForPR(ctx context.Context, owner, repo string, mrIID int) iter.Seq2[platform.ReviewCommentWithRef, error] {
	// A per-item child listing (labels, assignees, reviews, commits,
	// files, comments of ONE issue/PR) is read as a truth set on refresh
	// and gap fill; its pages are ascending with no since, so a new child
	// lands on the LAST page while page 1 stays byte-stable — a cached
	// ETag would 304 page 1 and end the walk before it (pass 31,
	// v0.28.18). Never conditional.
	ctx = platform.WithoutETag(ctx)
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d/discussions", pp, mrIID)
	return func(yield func(platform.ReviewCommentWithRef, error) bool) {
		for disc, err := range platform.PaginateGitLab[glDiscussion](ctx, c.http, path) {
			if err != nil {
				yield(platform.ReviewCommentWithRef{}, err)
				return
			}
			for _, note := range disc.Notes {
				if note.System || note.Position == nil {
					continue
				}
				pos := note.Position
				side := "RIGHT"
				if pos.OldLine != nil && pos.NewLine == nil {
					side = "LEFT"
				}
				var line, origLine, startLine, origStartLine *int
				line = pos.NewLine
				origLine = pos.OldLine
				if pos.LineRange != nil {
					startLine = pos.LineRange.Start.NewLine
					origStartLine = pos.LineRange.Start.OldLine
				}
				msg := model.Message{
					PlatformMsgID: note.ID,
					PlatformID:    model.PlatformGitLab,
					Text:          note.Body,
					Timestamp:     note.CreatedAt,
					AuthorRef:     glUserToRef(note.Author),
				}
				comment := model.ReviewComment{
					PlatformSrcID:     note.ID,
					Path:              pos.NewPath,
					CommitID:          pos.HeadSHA,
					OriginalCommitID:  pos.BaseSHA,
					Line:              line,
					OriginalLine:      origLine,
					Side:              side,
					StartLine:         startLine,
					OriginalStartLine: origStartLine,
					UpdatedAt:         note.UpdatedAt,
				}
				if !yield(platform.ReviewCommentWithRef{Message: msg, Comment: comment}, nil) {
					return
				}
			}
		}
	}
}

// --- ReleaseCollector ---

func (c *Client) ListReleases(ctx context.Context, owner, repo string) iter.Seq2[model.Release, error] {
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/releases?sort=desc&order_by=released_at", pp)

	return func(yield func(model.Release, error) bool) {
		for raw, err := range platform.PaginateGitLab[glRelease](ctx, c.http, path) {
			if err != nil {
				yield(model.Release{}, err)
				return
			}
			if !yield(model.Release{
				ID:          raw.TagName, // GitLab doesn't expose numeric release IDs
				Name:        raw.Name,
				Description: raw.Description,
				Author:      raw.Author.Username,
				TagName:     raw.TagName,
				URL:         raw.Links.Self,
				CreatedAt:   raw.CreatedAt,
				PublishedAt: raw.ReleasedAt,
				Origin: model.DataOrigin{
					ToolSource: "aveloxis",
					DataSource: "GitLab API",
				},
			}, nil) {
				return
			}
		}
	}
}

// --- ContributorCollector ---

func (c *Client) ListContributors(ctx context.Context, owner, repo string) iter.Seq2[model.Contributor, error] {
	pp := projectPath(owner, repo)

	return func(yield func(model.Contributor, error) bool) {
		// First: project members (users with explicit access).
		membersPath := fmt.Sprintf("/projects/%s/members/all", pp)
		for raw, err := range platform.PaginateGitLab[glMember](ctx, c.http, membersPath) {
			if err != nil {
				yield(model.Contributor{}, err)
				return
			}
			// GitLab access_level >= 50 (Owner) approximates GitHub's site_admin.
			// 50 = Owner, 40 = Maintainer, 30 = Developer, 20 = Reporter, 10 = Guest.
			isAdmin := raw.AccessLevel >= 50
			if !yield(model.Contributor{
				Login: raw.Username,
				Identities: []model.ContributorIdentity{{
					Platform:  model.PlatformGitLab,
					UserID:    raw.ID,
					Login:     raw.Username,
					Name:      raw.Name,
					AvatarURL: raw.AvatarURL,
					URL:       raw.WebURL,
					IsAdmin:   isAdmin,
					State:     raw.State,
				}},
			}, nil) {
				return
			}
		}

		// Second: git contributors (from repository commits). GitLab gives
		// a git author NAME, an address and commit counts: no username and
		// no user id. The name is therefore never a Login (operator,
		// 2026-11-29: cntrb_login holds a forge username, never a person's
		// name; before, the name was yielded as Login, and a forge user
		// whose login equalled it was matched to the author's row). A git
		// author is a person known by an address: it is yielded with an
		// empty Login and no identity, which the staged processor stores as
		// an email-only contributor (db.EnsureGitAuthorContributors). An
		// entry with no address a person can be known by is not yielded: a
		// name alone identifies nobody (SR-6).
		contribPath := fmt.Sprintf("/projects/%s/repository/contributors", pp)
		var withoutAddress int
		for raw, err := range platform.PaginateGitLab[glContributor](ctx, c.http, contribPath) {
			if err != nil {
				// A stop ends the listing quietly (0.29.309, review round
				// 1, IC-2).
				if ctx.Err() != nil {
					return
				}
				// The forge's answer about the project (the skip class: the
				// 403 this endpoint gives for some repositories, a 404, a
				// listing past the pagination cap): the members stand and
				// the listing ends, logged, not an error (the staged
				// collector's isOptionalEndpointSkip class).
				if platform.ClassifyError(err) == platform.ClassSkip {
					c.logger.Warn("git contributors not listed: GitLab's answer for this project's repository contributors is a skip, not a failure; the project members were listed",
						"owner", owner, "repo", repo, "error", err)
					return
				}
				// Any other failure survived the client's retries: it is
				// the caller's, as GitHub's ListContributors yields every
				// error (before, it was logged and swallowed, and the
				// listing looked complete). It is marked as an optional
				// listing's (platform.ErrOptionalListingFailed; 0.29.311,
				// review round 3, I3-F3, the sentinel moved there from
				// this package): the staged collector records it and does
				// not fail the job for it (0.29.310, review round 2,
				// ID2-F2). A difference from GitHub on purpose: GitHub's
				// ListContributors is one listing, of accounts with ids,
				// and its failure fails the job. GitLab's git contributors
				// are authors known by an address alone, which the
				// facade's commits give too; GitLab computes the listing
				// from the repository, it times out on large ones, and
				// failing the job for it held last_collected back for good
				// on every such project (0.29.309, IC-2). The members, the
				// half with user ids, were listed in full before it.
				yield(model.Contributor{}, fmt.Errorf("git contributors: %w: %w", platform.ErrOptionalListingFailed, err))
				return
			}
			author, ok := gitAuthorContributor(raw)
			if !ok {
				withoutAddress++
				continue
			}
			if !yield(author, nil) {
				return
			}
		}
		if withoutAddress > 0 {
			c.logger.Info("git contributors without a usable address were left out (a name alone identifies nobody)",
				"owner", owner, "repo", repo, "count", withoutAddress)
		}
	}
}

// gitAuthorContributor is the contributor a git contributors entry stands
// for: the address (trimmed) and the author name, with no Login and no
// identity. It reports false for an entry whose address is none, a GitHub
// noreply address or an automated sender's (model.NeverAnAliasEmail, the
// one rule for the addresses that never stand for a person).
func gitAuthorContributor(raw glContributor) (model.Contributor, bool) {
	address := strings.TrimSpace(raw.Email)
	if model.NeverAnAliasEmail(address) {
		return model.Contributor{}, false
	}
	return model.Contributor{Email: address, FullName: strings.TrimSpace(raw.Name)}, true
}

// UserProfileByID reads one GitLab user's public profile by its numeric
// id (0.29.283): GET /users/:id. The id is exact, where a username can be
// taken over by another account, and this route is the one that carries the
// organization and the location (the list route /users?username= answers
// with the basic fields only). The contributor it returns carries the
// profile's company and location and one GitLab identity whose UserID is
// the id GitLab ANSWERED with: the caller compares it with the id it asked
// for before it writes anything.
func (c *Client) UserProfileByID(ctx context.Context, id int64) (*model.Contributor, error) {
	var raw glUser
	if err := c.http.GetJSON(ctx, fmt.Sprintf("/users/%d", id), &raw); err != nil {
		return nil, err
	}
	return &model.Contributor{
		Login:    raw.Username,
		FullName: raw.Name,
		Company:  raw.Company,
		Location: raw.Location,
		Identities: []model.ContributorIdentity{{
			Platform: model.PlatformGitLab,
			UserID:   raw.ID,
			Login:    raw.Username,
			Name:     raw.Name,
			State:    raw.State,
		}},
	}, nil
}

func (c *Client) EnrichContributor(ctx context.Context, login string) (*model.Contributor, error) {
	// GitLab: /users?username=login returns an array.
	path := fmt.Sprintf("/users?username=%s", url.QueryEscape(login))
	var users []glUser
	if err := c.http.GetJSON(ctx, path, &users); err != nil {
		return nil, err
	}
	if len(users) == 0 {
		return nil, fmt.Errorf("user %q not found", login)
	}
	raw := users[0]
	var createdAt time.Time
	if raw.CreatedAt != "" {
		createdAt, _ = time.Parse(time.RFC3339, raw.CreatedAt)
	}
	// Set canonical email from the public email if it's a real address
	// (not a noreply). This eliminates duplicate API calls from
	// a second GET /users/{id} pass (the old ResolveEmailsToCanonical).
	var canonical string
	if raw.PublicEmail != "" && !strings.Contains(strings.ToLower(raw.PublicEmail), "noreply") {
		canonical = raw.PublicEmail
	}

	return &model.Contributor{
		Login:     raw.Username,
		Email:     raw.PublicEmail,
		FullName:  raw.Name,
		Company:   raw.Company,
		Location:  raw.Location,
		Canonical: canonical,
		CreatedAt: createdAt,
		Identities: []model.ContributorIdentity{{
			Platform:  model.PlatformGitLab,
			UserID:    raw.ID,
			Login:     raw.Username,
			Name:      raw.Name,
			Email:     raw.PublicEmail,
			AvatarURL: raw.AvatarURL,
			URL:       raw.WebURL,
			State:     raw.State,
		}},
	}, nil
}

// --- RepoCollector ---

func (c *Client) FetchRepoInfo(ctx context.Context, owner, repo string) (*model.RepoInfo, error) {
	pp := projectPath(owner, repo)

	// Primary project data with statistics (gives commit count, fork count, star count).
	path := fmt.Sprintf("/projects/%s?statistics=true", pp)
	var raw glProject
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, err
	}

	license := ""
	if raw.License != nil {
		license = raw.License.Name
	}
	commitCount := 0
	if raw.Statistics != nil {
		commitCount = raw.Statistics.CommitCount
		if commitCount == 0 {
			// Common: GitLab populates statistics.commit_count via an async
			// background job, so freshly-imported / mirrored / recently-pushed
			// projects return 0 until the stats worker catches up. The facade
			// phase + BackfillGitLabCommitCount will patch repo_info later.
			c.logger.Info("GitLab reports commit_count=0; will backfill from facade if non-empty",
				"owner", owner, "repo", repo)
		}
	} else {
		// GitLab omits the statistics object entirely when the token lacks
		// Reporter+ access on a private project, or on some self-managed
		// instances with custom permission rules. Surface this so ops can
		// distinguish "real zero commits" from "token too narrow".
		c.logger.Warn("GitLab returned no statistics object; commit_count will be 0 until facade backfill",
			"owner", owner, "repo", repo,
			"hint", "token may lack Reporter+ access on private project")
	}

	// GitLab issues_statistics endpoint — gives total and by-state counts in one call.
	// GET /projects/:id/issues_statistics returns:
	//   { "statistics": { "counts": { "all": N, "closed": N, "opened": N } } }
	var issueStats struct {
		Statistics struct {
			Counts struct {
				All    int `json:"all"`
				Closed int `json:"closed"`
				Opened int `json:"opened"`
			} `json:"counts"`
		} `json:"statistics"`
	}
	issueStatsPath := fmt.Sprintf("/projects/%s/issues_statistics", pp)
	issuesUnknown := false
	// open_issues comes from the same statistics read as the totals so
	// the triple (all / closed / opened) is one snapshot; the project
	// payload's open_issues_count is the fallback only where the
	// statistics were not read. Disabled → definitive 0; unknown → the
	// store carries the prior snapshot's value forward with the totals.
	openIssues := raw.OpenIssuesCount
	if !featureEnabled(raw.IssuesAccessLevel, raw.IssuesEnabled) {
		openIssues = 0
		// Definitive zero, not unknown: the feature is DISABLED, so there
		// is nothing to count and the probe would only 404 (and log) every
		// cycle. Not raw.IssuesEnabled — that is feature_available?(user)
		// and reads false for a members-only feature this token cannot
		// see, where the honest answer is "unknown". issueStats stays zero.
	} else if err := c.http.GetJSON(ctx, issueStatsPath, &issueStats); err != nil {
		// A stop is not a count that is unavailable: no snapshot is
		// returned, since every read after this one would run on a context
		// that has ended, and the caller gets the error.
		if ctx.Err() != nil {
			return nil, err
		}
		// v0.28.18: mark unknown — the store carries the prior snapshot's
		// counts forward; a fabricated 0 would rotate the accurate snapshot
		// away and hide the repo from the gap healer's pr_count/issues_count
		// predicates.
		issuesUnknown = true
		c.logger.Warn("issue statistics unavailable — issue counts marked unknown, prior snapshot's counts carry forward",
			"owner", owner, "repo", repo, "error", err)
	} else {
		openIssues = issueStats.Statistics.Counts.Opened
	}

	// GitLab merge_requests count by state.
	// The /merge_requests endpoint returns X-Total header with per_page=1 for cheap counts.
	// v0.28.18: each probe carries an error arm (SR-16). A transport/HTTP
	// failure OR GitLab's documented X-Total omission above 10,000 records
	// marks the PR counts unknown instead of storing 0.
	prUnknown := false
	mrCounts := map[string]int{}
	if featureEnabled(raw.MergeRequestsAccessLevel, raw.MergeRequestsEnabled) { // the one rule — see the issues gate above
		for _, state := range []string{"opened", "closed", "merged"} {
			n, err := c.countGitLabResource(ctx, pp, "merge_requests", state)
			if err == nil {
				mrCounts[state] = n
				continue
			}
			// A stop, as for the issue statistics above.
			if ctx.Err() != nil {
				return nil, err
			}
			if errors.Is(err, errCountUnavailable) {
				// GitLab's documented >10,000-record header omission: ask
				// GraphQL, which counts every state in one query.
				if gql, gerr := c.mrCountsViaGraphQL(ctx, owner, repo); gerr == nil {
					mrCounts = gql
					c.logger.Info("merge request counts above GitLab's X-Total limit — resolved via GraphQL",
						"owner", owner, "repo", repo, "opened", gql["opened"], "closed", gql["closed"], "merged", gql["merged"])
				} else if ctx.Err() != nil {
					// A stop during the GraphQL count, as for the REST
					// counts above.
					return nil, gerr
				} else {
					prUnknown = true
					c.logger.Info("merge request counts unavailable (above GitLab's 10,000-record X-Total limit and GraphQL count failed) — PR counts marked unknown, prior snapshot's counts carry forward",
						"owner", owner, "repo", repo, "state", state, "error", err, "graphql_error", gerr)
				}
				break
			}
			prUnknown = true
			c.logger.Warn("merge request count unavailable — PR counts marked unknown, prior snapshot's counts carry forward",
				"owner", owner, "repo", repo, "state", state, "error", err)
			break
		}
	} // merge requests disabled: definitive zero, no probes, no log.
	mrOpen, mrClosed, mrMerged := mrCounts["opened"], mrCounts["closed"], mrCounts["merged"]
	mrTotal := mrOpen + mrClosed + mrMerged
	if prUnknown {
		mrOpen, mrClosed, mrMerged, mrTotal = 0, 0, 0, 0
	}

	status := "Active"
	if raw.Archived {
		status = "Archived"
	}

	// Community profile files — detect CHANGELOG, CONTRIBUTING, CODE_OF_CONDUCT, SECURITY
	// from the repository root via the /repository/tree endpoint.
	// A stop during this read leaves it empty, and is returned by the
	// languages read below, which fails on the context that has ended: no
	// snapshot is built from it.
	community := c.fetchCommunityFiles(ctx, pp)

	// v0.23.0: language breakdown via /projects/:id/languages.
	// GitLab returns percentages as floats (e.g. {"Go": 84.5}). We
	// normalize to integers by multiplying by 100 to preserve one
	// decimal place of precision — so 84.5% becomes 8450. Top entry
	// by value is mirrored in primary_language.
	var languages map[string]int
	primaryLang := ""
	var langRaw map[string]float64
	langPath := fmt.Sprintf("/projects/%s/languages", pp)
	if err := c.http.GetJSON(ctx, langPath, &langRaw); err != nil {
		// A stop, as for the counts above: not a languages read that
		// failed, and no snapshot without it.
		if ctx.Err() != nil {
			return nil, err
		}
		c.logger.Info("GitLab languages endpoint failed (non-fatal)",
			"owner", owner, "repo", repo, "error", err)
	} else if len(langRaw) > 0 {
		languages = make(map[string]int, len(langRaw))
		var topName string
		var topVal float64
		for name, pct := range langRaw {
			// v0.27.39: round, don't floor — 84.999% is 8500, not 8499.
			languages[name] = int(math.Round(pct * 100))
			if pct > topVal {
				topVal = pct
				topName = name
			}
		}
		primaryLang = topName
	}

	// v0.27.78 — GitLab reports fork lineage via forked_from_project;
	// its presence IS the fork flag (no separate boolean exists).
	forkParent := ""
	isFork := false
	if raw.ForkedFromProject != nil {
		isFork = true
		forkParent = raw.ForkedFromProject.PathWithNamespace
	}

	return &model.RepoInfo{
		FullName:           raw.PathWithNamespace,
		PlatformRepoID:     model.ForgeIDString(raw.ID), // v0.27.102 — rename-proof numeric identity
		CreatedAt:          raw.CreatedAt,               // v0.27.104
		Keywords:           strings.Join(raw.Topics, ","),
		LastUpdated:        raw.LastActivityAt,
		IssuesEnabled:      featureEnabled(raw.IssuesAccessLevel, raw.IssuesEnabled),
		PRsEnabled:         featureEnabled(raw.MergeRequestsAccessLevel, raw.MergeRequestsEnabled),
		WikiEnabled:        featureEnabled(raw.WikiAccessLevel, raw.WikiEnabled),
		PagesEnabled:       featureEnabled(raw.PagesAccessLevel, false), // no pages_enabled boolean exists; an absent level is not an observed feature
		IsFork:             isFork,
		ForkParent:         forkParent,
		ForkCount:          raw.ForksCount,
		StarCount:          raw.StarCount,
		OpenIssues:         openIssues,
		DefaultBranch:      raw.DefaultBranch,
		License:            license,
		LicenseFile:        license,
		CommitCount:        commitCount,
		IssuesCount:        issueStats.Statistics.Counts.All,
		IssuesClosed:       issueStats.Statistics.Counts.Closed,
		PRCount:            mrTotal,
		PRsOpen:            mrOpen,
		PRsClosed:          mrClosed,
		PRsMerged:          mrMerged,
		PRCountUnknown:     prUnknown,
		IssuesCountUnknown: issuesUnknown,
		Description:        raw.Description,
		PrimaryLanguage:    primaryLang,
		Languages:          languages,
		ChangelogFile:      community.Changelog,
		ContributingFile:   community.Contributing,
		CodeOfConductFile:  community.CodeOfConduct,
		SecurityIssueFile:  community.Security,
		Status:             status,
		Private:            raw.Visibility != "public", // 0.29.140: internal is not public to an unauthenticated probe
		Origin: model.DataOrigin{
			ToolSource: "aveloxis",
			DataSource: "GitLab API",
		},
	}, nil
}

// communityFiles holds the presence status of standard community profile files.
type communityFiles struct {
	Changelog     string // "present" or ""
	Contributing  string
	CodeOfConduct string
	Security      string
}

// fetchCommunityFiles checks the GitLab repository root for common community
// profile files (CHANGELOG, CONTRIBUTING, CODE_OF_CONDUCT, SECURITY).
// Uses the /projects/:id/repository/tree endpoint with a single API call.
// Returns empty strings on any error (graceful degradation — missing community
// file data is not worth failing the entire repo info collection).
func (c *Client) fetchCommunityFiles(ctx context.Context, projectPath string) communityFiles {
	var result communityFiles
	path := fmt.Sprintf("/projects/%s/repository/tree?per_page=100&ref=HEAD", projectPath)
	var tree []struct {
		Name string `json:"name"`
		Type string `json:"type"` // "blob" or "tree"
	}
	if err := c.http.GetJSON(ctx, path, &tree); err != nil {
		return result
	}

	for _, entry := range tree {
		if entry.Type != "blob" {
			continue
		}
		name := strings.ToLower(entry.Name)
		base := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(name, ".md"), ".rst"), ".txt")

		switch {
		case base == "changelog" || base == "changes" || base == "history":
			result.Changelog = "present"
		case base == "contributing":
			result.Contributing = "present"
		case base == "code_of_conduct" || base == "code-of-conduct":
			result.CodeOfConduct = "present"
		case base == "security":
			result.Security = "present"
		}
	}
	return result
}

// countGitLabResource returns the total count for a filtered resource using
// per_page=1 and reading the X-Total response header. This is the cheapest way
// to get counts from GitLab without paginating through all results.
func (c *Client) countGitLabResource(ctx context.Context, projectPath, resource, state string) (int, error) {
	path := fmt.Sprintf("/projects/%s/%s?state=%s&per_page=1", projectPath, resource, state)
	// v0.28.17: ETag-free — a header reader cannot use a 304.
	// v0.28.18: the error arm is the caller's (SR-16). Pre-.18 this
	// returned 0 on ANY failure — a transient 5xx on one probe stored
	// pr_count = 0 and rotated the accurate prior snapshot to history.
	resp, err := c.http.Get(platform.WithoutETag(ctx), path)
	if err != nil {
		return 0, fmt.Errorf("%s?state=%s: %w", resource, state, err)
	}
	resp.Body.Close()
	total := resp.Header.Get("X-Total")
	if total == "" {
		return 0, fmt.Errorf("%s?state=%s: %w", resource, state, errCountUnavailable)
	}
	n, err := strconv.Atoi(total)
	if err != nil {
		return 0, fmt.Errorf("%s?state=%s: X-Total %q: %w", resource, state, total, err)
	}
	return n, nil
}

// mrCountsViaGraphQL counts merge requests per state through GitLab's
// GraphQL API (v0.28.18) — the only count that works above the REST
// X-Total limit. One query, three aliased connections; a nil project
// (private / vanished) is an error, never a zero. Live-verified
// 2026-08-27 against the public petsc/petsc: opened 232 / merged 8400 /
// closed 834 alongside the REST X-Totals. Fast-fail retry budget: this
// is a fallback, not a place to spend a 10-retry chain.
func (c *Client) mrCountsViaGraphQL(ctx context.Context, owner, repo string) (map[string]int, error) {
	endpoint := strings.TrimSuffix(c.http.BaseURL(), platform.GitLabAPISuffix) + "/api/graphql"
	const query = `query($fullPath: ID!) {
		project(fullPath: $fullPath) {
			opened: mergeRequests(state: opened) { count }
			closed: mergeRequests(state: closed) { count }
			merged: mergeRequests(state: merged) { count }
		}
	}`
	// Every alias is a POINTER: parseGraphQLResponse tolerates per-path
	// errors (a resolver timeout on one count nulls that alias and still
	// returns data), and a null alias decoded as a plain struct would read
	// as count 0 — the fabricated zero this whole path exists to avoid.
	type count struct{ Count int }
	var out struct {
		Project *struct {
			Opened *count `json:"opened"`
			Closed *count `json:"closed"`
			Merged *count `json:"merged"`
		} `json:"project"`
	}
	if err := c.http.GraphQLAt(platform.WithGraphQLFastFail(ctx), endpoint, query,
		map[string]any{"fullPath": owner + "/" + repo}, &out); err != nil {
		return nil, err
	}
	if out.Project == nil {
		return nil, fmt.Errorf("graphql project %s/%s is null (not visible to this token)", owner, repo)
	}
	if out.Project.Opened == nil || out.Project.Closed == nil || out.Project.Merged == nil {
		return nil, fmt.Errorf("graphql project %s/%s returned a null count (per-path error) — counts unknown", owner, repo)
	}
	return map[string]int{"opened": out.Project.Opened.Count, "closed": out.Project.Closed.Count, "merged": out.Project.Merged.Count}, nil
}

// errCountUnavailable: GitLab omits X-Total (and X-Total-Pages) on any
// listing whose result exceeds 10,000 records, for performance. A missing
// header on a 200 is therefore "more than we can count this way", never
// "zero". Callers mark the count unknown so the prior snapshot carries.
var errCountUnavailable = errors.New("X-Total header absent (GitLab omits it above 10,000 records)")

// cloneStatsDays is the length of the period GitLab's statistics endpoint
// serves: the 30 UTC days ending on the current one.
const cloneStatsDays = 30

// cloneStatsSource is the data_source of the daily rows below.
const cloneStatsSource = "GitLab API"

// FetchCloneStats returns one row per day of the 30 UTC days ending on
// the collection day, oldest first, from GET /projects/:id/statistics.
// GitLab lists only days that had a fetch, so an omitted day is stored
// as 0. The counts are HTTP clones and pulls together (never SSH) and
// GitLab counts no distinct cloners, so UniqueClones stays nil. Below
// the Reporter role (GitLab's permissions table, docs.gitlab.com/user/
// permissions, lists "View project traffic statistics" from Reporter
// up) the endpoint answers 403 (404 for an unreadable
// project), both ClassSkip.
func (c *Client) FetchCloneStats(ctx context.Context, owner, repo string) ([]model.RepoClone, int, error) {
	const endpoint = "GET /projects/:id/statistics"
	var raw glProjectStatistics
	// Read through Get, not GetJSON, for the response's Date header:
	// the window below is the one GitLab computed, and only GitLab's
	// own clock states it. WithoutETag keeps a repeat read a full
	// answer rather than a 304 with no header to read.
	resp, err := c.http.Get(platform.WithoutETag(ctx), fmt.Sprintf("/projects/%s/statistics", projectPath(owner, repo)))
	if err != nil {
		return nil, 0, fmt.Errorf("%s: %w", endpoint, err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		return nil, 0, fmt.Errorf("%s: %w", endpoint, err)
	}
	if raw.Fetches == nil {
		return nil, 0, fmt.Errorf("%s: answer has no fetches member", endpoint)
	}
	// A malformed answer must be an error, never a period of zeros: a
	// day with a missing count is not a day of 0 fetches, and 30 stored
	// zeros would overwrite counts already collected.
	if raw.Fetches.Days == nil {
		return nil, 0, fmt.Errorf("%s: fetches has no days array", endpoint)
	}

	today := cloneStatsToday(resp, c.now)
	oldest := today.AddDate(0, 0, 1-cloneStatsDays)

	counts := make(map[string]int, len(*raw.Fetches.Days))
	for _, listed := range *raw.Fetches.Days {
		day, err := time.Parse(time.DateOnly, listed.Date)
		if err != nil {
			return nil, 0, fmt.Errorf("%s: unreadable date %q: %w", endpoint, listed.Date, err)
		}
		if listed.Count == nil {
			return nil, 0, fmt.Errorf("%s: day %s has no count", endpoint, listed.Date)
		}
		// A day listed twice would be a GitLab bug; the last listing
		// wins. A day outside the period (a clock edge between GitLab
		// and this host) is never looked up below, so it is not stored.
		counts[day.Format(time.DateOnly)] = *listed.Count
	}

	clones := make([]model.RepoClone, cloneStatsDays)
	for i := range clones {
		day := oldest.AddDate(0, 0, i)
		clones[i] = model.RepoClone{
			Timestamp:   day,
			TotalClones: counts[day.Format(time.DateOnly)],
			Origin:      model.DataOrigin{DataSource: cloneStatsSource},
		}
	}
	return clones, 0, nil
}

// cloneStatsToday is the UTC day the statistics window ends on: the
// response's Date header, or the host clock when the header is absent or
// unreadable (a proxy that strips it, a clock that cannot be parsed).
//
// The endpoint's 30 days are computed on GitLab's clock, and the header
// is the only statement of it in the answer. Zero-filling from this
// host's day instead erases a stored count whenever the two disagree:
// GitLab has crossed midnight and expired its oldest day, so it lists
// nothing for the day this host still includes, and the 0 written over
// it is one no later read can recover (the daily row is keyed by day and
// the latest read wins). The header cannot be stale here: the read is
// ETag-free, so every answer carries one.
func cloneStatsToday(resp *http.Response, now func() time.Time) time.Time {
	if d := resp.Header.Get("Date"); d != "" {
		if t, err := http.ParseTime(d); err == nil {
			y, m, day := t.UTC().Date()
			return time.Date(y, m, day, 0, 0, 0, 0, time.UTC)
		}
	}
	if now == nil {
		now = time.Now
	}
	y, m, day := now().UTC().Date()
	return time.Date(y, m, day, 0, 0, 0, 0, time.UTC)
}

// FetchTraffic returns (nil, nil) without a request: GitLab has no API
// for page views, popular paths, referrers or unique visitors and
// cloners, so there is no traffic to collect. Its daily HTTP clone and
// pull counts are read by FetchCloneStats (GET /projects/:id/statistics).
func (c *Client) FetchTraffic(ctx context.Context, owner, repo string) (*model.RepoTraffic, error) {
	return nil, nil
}

// countDiffLines counts added and removed lines from a unified diff string.
func countDiffLines(diff string) (adds, dels int) {
	for _, line := range strings.Split(diff, "\n") {
		if len(line) == 0 {
			continue
		}
		switch line[0] {
		case '+':
			if !strings.HasPrefix(line, "+++") {
				adds++
			}
		case '-':
			if !strings.HasPrefix(line, "---") {
				dels++
			}
		}
	}
	return
}

// FetchIssueByNumber fetches a single issue by IID for targeted gap filling.
func (c *Client) FetchIssueByNumber(ctx context.Context, owner, repo string, number int) (*model.Issue, error) {
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/issues/%d", pp, number)
	var raw glIssue
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, err
	}
	state := raw.State
	if state == "opened" {
		state = "open"
	}
	issue := &model.Issue{
		PlatformID:   raw.ID,
		Number:       raw.IID,
		Title:        raw.Title,
		Body:         raw.Description,
		State:        state,
		HTMLURL:      raw.WebURL,
		CreatedAt:    raw.CreatedAt,
		UpdatedAt:    raw.UpdatedAt,
		ClosedAt:     raw.ClosedAt,
		CommentCount: raw.UserNotesCount,
		ReporterRef:  glUserToRef(raw.Author),
		Origin: model.DataOrigin{
			ToolSource: "aveloxis",
			DataSource: "GitLab API (gap fill)",
		},
	}
	if raw.ClosedBy != nil {
		issue.ClosedByRef = glUserToRef(*raw.ClosedBy)
	}
	return issue, nil
}

// FetchPRByNumber fetches a single merge request by IID for targeted gap filling.
func (c *Client) FetchPRByNumber(ctx context.Context, owner, repo string, number int) (*model.PullRequest, error) {
	pp := projectPath(owner, repo)
	path := fmt.Sprintf("/projects/%s/merge_requests/%d", pp, number)
	var raw glMergeRequest
	if err := c.http.GetJSON(ctx, path, &raw); err != nil {
		return nil, err
	}
	return mrToPullRequest(raw, prDataSourceGapFill), nil
}

// featureEnabled derives a repo_info *_enabled flag from GitLab's
// *_access_level when the payload carries it: "disabled" is the only
// off state — "private" is enabled-for-members, which the legacy
// *_enabled boolean (feature_available?(current_user)) reports as false
// to a token that is not a member, i.e. it would record a live feature
// as disabled. The boolean is the fallback only for older GitLab
// responses that omit the level.
func featureEnabled(accessLevel string, legacy bool) bool {
	if accessLevel == "" {
		return legacy
	}
	return accessLevel != "disabled"
}

// ForgetRepoETags drops every cached ETag under /projects/{path}/ — the
// scheduler's hook for a FAILED job (see the GitHub twin).
func (c *Client) ForgetRepoETags(owner, repo string) int {
	return c.http.ForgetETagsWithPrefix(fmt.Sprintf("/projects/%s/", projectPath(owner, repo)))
}
