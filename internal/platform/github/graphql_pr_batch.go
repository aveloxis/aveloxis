// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"context"
	"fmt"
	"iter"
	"strconv"
	"strings"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// StagedPR is a package-local alias for platform.StagedPR so existing
// test code in this package keeps compiling without a wider rename.
// All new code should use platform.StagedPR directly; this alias will
// be removed once the test files migrate.
type StagedPR = platform.StagedPR

// prBatchSize is how many PRs go into one GraphQL query. Lowered from 25
// to 10 in v0.18.22 (Fix B) after production repos like apache/spark and
// grpc/grpc hit GitHub's server-side "Timeout on validation of query" and
// mid-body stream-CANCEL limits. A 25-alias query with 8 child
// connections × (pre-Fix-A) 100 items could produce responses with tens
// of thousands of sub-records — too expensive for GitHub's planner.
// The smaller batch amortizes poorly on tiny repos but eliminates the
// expensive-query failure mode for active ones; net throughput was still
// better than REST in benchmarks because the per-query cost is bounded.
// Point budget is not a concern: each batch is ~2–10 points and the
// per-key GraphQL quota is 5000/hour.
const prBatchSize = 10

// FetchPRBatch fetches up to prBatchSize PRs and all their children in a
// single GraphQL query (repeating for each batch when len(numbers) > 25).
//
// Replaces the per-PR REST waterfall (ListPRLabels, ListPRAssignees,
// ListPRReviewers, ListPRReviews, ListPRCommits, ListPRFiles, FetchPRMeta,
// FetchPRRepos — 8 REST calls per PR) with one GraphQL call per batch,
// a ~200× reduction in HTTP round trips on a 500-PR repo.
//
// Oversized children (any connection with hasNextPage=true after the
// initial page) are paginated via follow-up GraphQL queries, keeping
// the whole operation on the GraphQL rail. Each follow-up is tiny
// (~2 points) because it requests just the one oversized connection
// with a cursor.
//
// Returns an error classified via platform.ClassifyError so callers in
// staged.go / refresh_open.go / gap_fill.go apply the right retry/skip
// semantics (ClassSkip for NOT_FOUND, ClassRateLimit for RATE_LIMITED,
// etc.). A response with no repository under it is
// platform.ErrGraphQLRootUnanswered (ClassFatal, 0.29.334): the batches
// fetched before it are returned beside the error.
func (c *Client) FetchPRBatch(ctx context.Context, owner, repo string, numbers []int) ([]StagedPR, error) {
	if len(numbers) == 0 {
		return nil, nil
	}

	var out []StagedPR
	for start := 0; start < len(numbers); start += prBatchSize {
		end := start + prBatchSize
		if end > len(numbers) {
			end = len(numbers)
		}
		batch, err := c.fetchPRBatchWithSubdivide(ctx, owner, repo, numbers[start:end])
		if err != nil {
			return out, err
		}
		out = append(out, batch...)
	}
	return out, nil
}

// fetchPRBatchWithSubdivide (v0.20.8 / Fix C) wraps fetchPRBatchOne
// with a transient-failure retry path that splits the offending
// slice in half and retries the halves separately. This protects
// against the failure pattern observed in May 9–12 production
// logs: a single batch of 10 PRs that contains one pathologically
// expensive PR (huge file count, deep review chain) trips GitHub's
// query planner with "Something went wrong" or exhausts the 10
// retries on a transient 5xx burst. Pre-Fix-C, one bad batch in
// 840 abandoned the remaining 700+ batches. Post-Fix-C, the bad
// batch splits to 5+5; if the 5 containing the bad PR also fails,
// it splits to 2+3; eventually the offending PR is isolated to a
// batch of 1, where it either succeeds (the smaller query may fit
// within GitHub's planner budget) or its individual failure
// surfaces cleanly without dragging down the rest of the work.
//
// Recursion depth is bounded by log2(prBatchSize). At prBatchSize=10
// the max depth is 4 sub-batches (10 → 5 → 2 → 1).
//
// Only ClassTransient and ClassRateLimit failures trigger
// subdivision. ClassFatal (schema validation errors, bad queries)
// and ClassAuth (token invalidation) bubble immediately because
// retrying smaller batches won't fix them. ClassSkip and
// ClassNotModified don't surface here — they're handled inside
// fetchPRBatchOne (NOT_FOUND aliases come back as null in the
// response, not as errors).
func (c *Client) fetchPRBatchWithSubdivide(ctx context.Context, owner, repo string, numbers []int) ([]StagedPR, error) {
	batch, err := c.fetchPRBatchOne(ctx, owner, repo, numbers)
	if err == nil {
		return batch, nil
	}

	class := platform.ClassifyError(err)
	switch class {
	case platform.ClassTransient, platform.ClassRateLimit:
		// Retryable: try subdivision below.
	default:
		// ClassFatal, ClassAuth, ClassSkip, ClassCanceled, ClassOK,
		// ClassNotModified all bubble immediately. ClassCanceled
		// (v0.27.28) matters here specifically: cancellation used to
		// classify Transient, so every `aveloxis stop` drove all
		// in-flight batches through the full 10→5→2→1 cascade and
		// fired the size-1 REST fallback against a dead context — 85
		// of each in one minute of the 2026-07-21 shutdown. The
		// OK/NotModified cases shouldn't occur on err != nil but
		// guard anyway.
		return nil, err
	}

	if len(numbers) <= 1 {
		// Already minimal — subdivision can't go further.
		//
		// v0.20.20 (Fix L): before bubbling, fall back to a
		// per-PR REST fetch. Production diagnostic on
		// 2026-05-13 attributed the dominant 502-after-retries
		// pattern to PRs with 60K+ character bodies tripping
		// GitHub's GraphQL 10-second gateway timeout. The REST
		// API streams list results sequentially and isn't
		// subject to the same aggregation timeout, so the same
		// PR fetched as 8 individual REST calls (PR + 7 child
		// connections + comments) typically succeeds.
		//
		// Only fires when the original GraphQL error
		// classified as ClassTransient/ClassRateLimit (the
		// outer switch above already enforced that), so we're
		// not throwing REST budget at fundamentally-broken
		// queries.
		c.logger.Warn("PR batch GraphQL exhausted at size 1 — falling back to REST",
			"owner", owner, "repo", repo,
			"pr_number", numbers[0], "graphql_error", err)
		restBatch, restErr := c.fetchPRBatchOneREST(ctx, owner, repo, numbers)
		if restErr == nil {
			c.logger.Info("REST fallback succeeded for huge-body PR",
				"owner", owner, "repo", repo, "pr_number", numbers[0])
			return restBatch, nil
		}
		c.logger.Warn("REST fallback also failed for PR",
			"owner", owner, "repo", repo,
			"pr_number", numbers[0],
			"rest_error", restErr, "original_graphql_error", err)
		// Return whatever REST partial we got (may be empty),
		// bubble the original GraphQL error so the job fails (and a
		// full collection or gap fill arms force_full_collect).
		return restBatch, err
	}

	mid := len(numbers) / 2
	c.logger.Info("subdividing failed PR batch on transient error",
		"owner", owner, "repo", repo,
		"size", len(numbers), "left_size", mid, "right_size", len(numbers)-mid,
		"error", err)

	leftBatch, leftErr := c.fetchPRBatchWithSubdivide(ctx, owner, repo, numbers[:mid])
	rightBatch, rightErr := c.fetchPRBatchWithSubdivide(ctx, owner, repo, numbers[mid:])

	out := make([]StagedPR, 0, len(leftBatch)+len(rightBatch))
	out = append(out, leftBatch...)
	out = append(out, rightBatch...)

	// If either half irrecoverably failed (sub-batch retry hit size 1
	// or returned a non-transient class), bubble that error so the
	// job fails for the repo (and a full collection or gap fill arms
	// its full recollect). We do still return the partial successful results so
	// Fix B's "stage partials" plumbing can use them.
	if leftErr != nil {
		return out, leftErr
	}
	if rightErr != nil {
		return out, rightErr
	}
	return out, nil
}

// restChildren reads one per-item REST child listing to its end; complete
// is false when it errored part-way, and out then holds the prefix read.
//
// The collector's drainChildren does the same with a per-repository failure
// counter. This package cannot import the collector, and the rescue names
// its unread parts in one WARN per pull request instead of counting them,
// so the two stay apart (recorded for L18).
func restChildren[T any](seq iter.Seq2[T, error]) (out []T, complete bool) {
	for item, err := range seq {
		if err != nil {
			return out, false
		}
		out = append(out, item)
	}
	return out, true
}

// fetchPRBatchOneREST is the v0.20.20 (Fix L) REST fallback
// invoked by fetchPRBatchWithSubdivide at size 1 — i.e., when
// the GraphQL path can't reduce the batch any further but the
// single remaining PR still trips a transient classification
// (typically 502 from GitHub's 10-second gateway timeout on
// PRs with 60K+ character bodies).
//
// Composes the existing platform-level REST methods that
// CLAUDE.md's "What stays forever" section explicitly
// preserves for this purpose: FetchPRByNumber + the seven
// child-list iterators + FetchPRMeta + FetchPRRepos +
// ListCommentsForPR. The returned StagedPR has the same shape
// as a successful GraphQL batch so the staging pipeline and
// processor can't tell which path filled it in.
//
// ListCommentsForPR is the load-bearing extra: in
// full-GraphQL mode (pr_child_mode=graphql AND
// listing_mode=graphql) the collector's collectMessages
// SKIPS the repo-wide /issues/comments REST iterator
// entirely via the v0.18.5 fullGraphQLMode gate. The inline
// comments delivered by the prNodeFragment.comments
// connection are the only conversation-comment source. If the
// REST fallback didn't fetch them per-PR, the rescued PR
// would land with zero conversation comments. ListReviewComments
// (inline diff comments) always runs from REST regardless of
// mode, so those are already covered without an explicit call
// here.
func (c *Client) fetchPRBatchOneREST(ctx context.Context, owner, repo string, numbers []int) ([]StagedPR, error) {
	out := make([]StagedPR, 0, len(numbers))
	for _, num := range numbers {
		pr, err := c.FetchPRByNumber(ctx, owner, repo, num)
		if err != nil {
			// On REST-side skip (404 — PR deleted between
			// enumeration and now), drop the PR silently
			// matching the GraphQL null-alias semantics in
			// fetchPRBatchOne. On anything else (rate limit,
			// transient, fatal), bubble.
			class := platform.ClassifyError(err)
			if class == platform.ClassSkip || class == platform.ClassNotModified {
				continue
			}
			return out, fmt.Errorf("REST fallback PR #%d: %w", num, err)
		}
		envelope := StagedPR{PR: *pr}

		// Children. A listing that errors part-way is told apart by kind
		// (0.29.335, the 0.29.334 rule of the collector's drainChildren,
		// which this function was not swept for): labels, assignees and
		// reviewers are REPLACED from the staged set by the store, so a
		// prefix would delete stored rows, and they are staged only from
		// a complete listing; reviews, commits and files are only added
		// to, so their prefix is kept, which is still better than losing
		// the rescued PR.
		var incomplete []string
		if labels, ok := restChildren(c.ListPRLabels(ctx, owner, repo, num)); ok {
			envelope.Labels = labels
		} else {
			incomplete = append(incomplete, "labels")
		}
		if assignees, ok := restChildren(c.ListPRAssignees(ctx, owner, repo, num)); ok {
			envelope.Assignees = assignees
		} else {
			incomplete = append(incomplete, "assignees")
		}
		if reviewers, ok := restChildren(c.ListPRReviewers(ctx, owner, repo, num)); ok {
			envelope.Reviewers = reviewers
		} else {
			incomplete = append(incomplete, "reviewers")
		}
		var ok bool
		if envelope.Reviews, ok = restChildren(c.ListPRReviews(ctx, owner, repo, num)); !ok {
			incomplete = append(incomplete, "reviews")
		}
		if envelope.Commits, ok = restChildren(c.ListPRCommits(ctx, owner, repo, num)); !ok {
			incomplete = append(incomplete, "commits")
		}
		if envelope.Files, ok = restChildren(c.ListPRFiles(ctx, owner, repo, num)); !ok {
			incomplete = append(incomplete, "files")
		}
		if head, base, merr := c.FetchPRMeta(ctx, owner, repo, num); merr == nil {
			envelope.MetaHead = head
			envelope.MetaBase = base
		} else {
			incomplete = append(incomplete, "branch data")
		}
		if headRepo, baseRepo, rerr := c.FetchPRRepos(ctx, owner, repo, num); rerr == nil {
			envelope.RepoHead = headRepo
			envelope.RepoBase = baseRepo
		} else {
			incomplete = append(incomplete, "head and base repositories")
		}

		// Conversation comments — see function docstring for why this is
		// required in full-GraphQL mode. Only added to, so a prefix is
		// kept.
		if envelope.Comments, ok = restChildren(c.ListCommentsForPR(ctx, owner, repo, num)); !ok {
			incomplete = append(incomplete, "comments")
		}
		if len(incomplete) > 0 && ctx.Err() == nil {
			c.logger.Warn("REST rescue of a pull request: some of its parts could not be read in full — labels, assignees and reviewers among them are left as stored, the others keep what was read",
				"owner", owner, "repo", repo, "pr_number", num, "incomplete", strings.Join(incomplete, ","))
		}

		out = append(out, envelope)
	}
	return out, nil
}

// fetchPRBatchOne handles a single batch (≤ prBatchSize PRs).
func (c *Client) fetchPRBatchOne(ctx context.Context, owner, repo string, numbers []int) ([]StagedPR, error) {
	query := buildPRBatchQuery(len(numbers))
	vars := map[string]any{"owner": owner, "repo": repo}
	for i, n := range numbers {
		vars[fmt.Sprintf("n%d", i)] = n
	}

	var resp prBatchResponse
	if err := c.http.GraphQL(ctx, query, vars, &resp); err != nil {
		return nil, fmt.Errorf("%w: %w", platform.ErrPRBatch, err)
	}

	out := make([]StagedPR, 0, len(numbers))
	repoData := resp.Repository
	if repoData == nil {
		// Not reached for a null repository, a null or absent data, or an
		// empty data object: the parser returns
		// platform.ErrGraphQLRootUnanswered for each (0.29.334, 0.30.2).
		// Reached only for a data object that holds other keys and no
		// repository key, which no answer to this query has.
		return out, nil
	}
	// A null alias is a deleted pull request only when nothing but the
	// forge's NOT_FOUND for it names it (aliasLoss). One nulled by any other
	// error is a pull request this batch lost (0.30.3): the error is
	// transient, so fetchPRBatchWithSubdivide retries smaller and at size 1
	// rescues the pull request through REST, whose own 404 is the deleted
	// case. Judged before any child walk, which the retry would repeat.
	for i, n := range numbers {
		alias := fmt.Sprintf("pr%d", i)
		if raw := repoData[alias]; raw != nil {
			continue
		}
		if e := aliasLoss(resp.pathErrors, alias); e != nil {
			kind := e.Type
			if kind == "" {
				kind = "untyped"
			}
			return out, fmt.Errorf("%w: pull request #%d came back null beside a %s error on %v (%s), which is not the forge saying it is gone: %w",
				platform.ErrPRBatch, n, kind, e.Path, e.Message, platform.ErrTransient)
		}
	}
	for i, n := range numbers {
		raw, ok := repoData[fmt.Sprintf("pr%d", i)]
		if !ok || raw == nil {
			// Alias missing, or null with no error naming it but the forge's
			// NOT_FOUND (the loop above returned for any other): the pull
			// request was deleted between the listing and this query. Skip
			// it; the enumerator will catch truly missing items on its next
			// pass.
			continue
		}
		staged := mapPRNodeToStagedPR(raw, n)
		// Paginate oversized children. Happens rarely (most PRs have
		// well under 100 of any child type), but must be correct when
		// it does — a 500-file refactor PR cannot silently become a
		// 100-file record.
		if err := c.paginateOversizedChildren(ctx, owner, repo, n, raw, &staged); err != nil {
			// platform.ErrPRBatch is the class the scheduler arms
			// force_full on (v0.18.24; typed since v0.29.71; a full
			// collection or gap fill only since 0.29.339): without it a
			// pagination-originated failure (pytorch shard 41, 2026-09-01)
			// never armed force_full while its batch-fetch siblings did.
			return out, fmt.Errorf("%w: paginating children for PR #%d: %w", platform.ErrPRBatch, n, err)
		}
		out = append(out, staged)
	}
	return out, nil
}

// aliasLoss returns the per-path error that nulled a batch alias, or nil
// when the null is a deleted pull request: no error names the alias, or the
// only ones naming it are the forge's NOT_FOUND on the alias itself
// (0.30.3). An error names the alias when its path is "repository", alias,
// and anything below; the alias is compared whole, so pr1 is not pr10.
// NOT_FOUND counts as deleted only on the alias itself. Below it
// (["repository","pr1","commits"]) the pull request exists and a child's
// failure nulled it, which is a loss like any other error. FORBIDDEN on the
// alias itself is skipped as NOT_FOUND is (round 1, A4): it is the forge's
// answer about the KEY (a token without pull-request read), and in a pool
// whose keys have the same permissions the REST rescue's own 403 is a skip
// too, so treating it as a loss changed no outcome and cost a subdivision
// cascade plus one REST request per pull request (19 GraphQL and 10 REST for
// a batch of 10). In a pool of mixed permissions another key might have read
// it; that case is on the worklist (§17 item 19), to be measured first.
func aliasLoss(errs []platform.GraphQLPathError, alias string) *platform.GraphQLPathError {
	for i := range errs {
		p := errs[i].Path
		if len(p) < 2 {
			continue
		}
		if root, _ := p[0].(string); root != "repository" {
			continue
		}
		if name, _ := p[1].(string); name != alias {
			continue
		}
		if len(p) == 2 && (errs[i].Type == "NOT_FOUND" || errs[i].Type == "FORBIDDEN") {
			continue
		}
		return &errs[i]
	}
	return nil
}

// buildPRBatchQuery generates the aliased GraphQL query for N PRs.
// GraphQL doesn't have a native "fetch these specific PRs by number"
// connection, so each PR is requested under a distinct alias (pr0, pr1,
// ...). The client decodes them by alias.
//
// Variable names pair with aliases ($n0 with pr0, etc.) so one query
// handles any N ≤ prBatchSize without the client generating literal
// numbers into the query string (which would defeat GitHub's query
// fingerprint caching and bloat logs).
func buildPRBatchQuery(n int) string {
	var sb strings.Builder
	sb.WriteString("query PRBatch($owner: String!, $repo: String!")
	for i := 0; i < n; i++ {
		sb.WriteString(", $n")
		sb.WriteString(strconv.Itoa(i))
		sb.WriteString(": Int!")
	}
	sb.WriteString(") {\n")
	sb.WriteString("  repository(owner: $owner, name: $repo) {\n")
	for i := 0; i < n; i++ {
		sb.WriteString("    pr")
		sb.WriteString(strconv.Itoa(i))
		sb.WriteString(": pullRequest(number: $n")
		sb.WriteString(strconv.Itoa(i))
		sb.WriteString(") {\n")
		sb.WriteString(prNodeFragment)
		sb.WriteString("    }\n")
	}
	sb.WriteString("  }\n")
	sb.WriteString("}\n")
	return sb.String()
}

// prNodeFragment is the selection set for a single pullRequest node.
// Field names must stay in sync with prBatchPRNode below; a drift between
// them shows up as zero-valued fields in the parsed output.
//
// childPageSize is baked in as 100 (GitHub's max); future tuning can
// switch to a template.
const prNodeFragment = `
      databaseId id number title body state locked
      createdAt updatedAt closedAt mergedAt url authorAssociation
      mergeCommit { oid }
      author {
        __typename login
        ... on User { id databaseId avatarUrl url name email }
        ... on Bot { id databaseId avatarUrl url }
        ... on Organization { id databaseId avatarUrl url name }
      }
      labels(first: 50) {
        nodes { id name color description isDefault }
        pageInfo { hasNextPage endCursor }
      }
      assignees(first: 50) {
        nodes { id databaseId login avatarUrl url name email }
        pageInfo { hasNextPage endCursor }
      }
      reviewRequests(first: 50) {
        nodes {
          requestedReviewer {
            __typename
            ... on User { id databaseId login avatarUrl url name email }
            ... on Bot { id databaseId login avatarUrl url }
          }
        }
        pageInfo { hasNextPage endCursor }
      }
      reviews(first: 50) {
        nodes {
          databaseId id state body submittedAt authorAssociation url
          author { __typename login ... on User { id databaseId avatarUrl url } ... on Bot { id databaseId avatarUrl url } ... on Organization { id databaseId avatarUrl url } }
          commit { oid }
        }
        pageInfo { hasNextPage endCursor }
      }
      comments(first: 50) {
        nodes {
          databaseId id body createdAt updatedAt url authorAssociation
          author { __typename login ... on User { id databaseId avatarUrl url name email } ... on Bot { id databaseId avatarUrl url } ... on Organization { id databaseId avatarUrl url } }
        }
        pageInfo { hasNextPage endCursor }
      }
      commits(first: 50) {
        nodes {
          commit {
            id oid message committedDate
            author {
              email name date
              user { databaseId login avatarUrl url name email }
            }
          }
        }
        pageInfo { hasNextPage endCursor }
      }
      files(first: 50) {
        nodes { path additions deletions }
        pageInfo { hasNextPage endCursor }
      }
      # Persistent scalar fields — stay populated even after branch deletion.
      # The headRef/baseRef object pointers go null once the branch is gone;
      # the *Name and *Oid scalars are frozen at PR-open time and live forever.
      # Without this distinction, meta rows (and by extension repo rows, which
      # require a meta_id) were missing for ~65% of PRs in phase 1's first
      # equivalence run against aveloxis/augur.
      headRefName
      headRefOid
      baseRefName
      baseRefOid
      headRepository {
        databaseId id nameWithOwner name isPrivate
        owner { __typename login ... on User { id databaseId } ... on Organization { id databaseId } }
      }
      baseRepository {
        databaseId id nameWithOwner name isPrivate
        owner { __typename login ... on User { id databaseId } ... on Organization { id databaseId } }
      }
`

// --- response decoding ------------------------------------------------

// prBatchResponse is the top-level decoded response. The repository field
// is a map so we can pluck aliases by name (pr0, pr1, ...); null values
// decode to nil.
//
// pathErrors holds the per-path errors the parser tolerated
// (platform.PathErrorReceiver, 0.30.3): a null alias is told apart from a
// deleted pull request by them (aliasLoss). It is not part of the answer,
// and json never decodes it.
type prBatchResponse struct {
	Repository map[string]*prBatchPRNode   `json:"repository"`
	pathErrors []platform.GraphQLPathError `json:"-"`
}

var _ platform.PathErrorReceiver = (*prBatchResponse)(nil)

// ReceivePathErrors keeps the per-path errors the parser tolerated.
func (r *prBatchResponse) ReceivePathErrors(errs []platform.GraphQLPathError) {
	r.pathErrors = errs
}

type prBatchPRNode struct {
	DatabaseID        int64      `json:"databaseId"`
	ID                string     `json:"id"`
	Number            int        `json:"number"`
	Title             string     `json:"title"`
	Body              string     `json:"body"`
	State             string     `json:"state"` // OPEN, CLOSED, MERGED
	Locked            bool       `json:"locked"`
	CreatedAt         time.Time  `json:"createdAt"`
	UpdatedAt         time.Time  `json:"updatedAt"`
	ClosedAt          *time.Time `json:"closedAt"`
	MergedAt          *time.Time `json:"mergedAt"`
	URL               string     `json:"url"`
	AuthorAssociation string     `json:"authorAssociation"`

	MergeCommit *struct {
		OID string `json:"oid"`
	} `json:"mergeCommit"`

	Author *prBatchUser `json:"author"`

	Labels         prBatchLabels     `json:"labels"`
	Assignees      prBatchUserConn   `json:"assignees"`
	ReviewRequests prBatchReviewReqs `json:"reviewRequests"`
	Reviews        prBatchReviews    `json:"reviews"`
	Commits        prBatchCommits    `json:"commits"`
	Files          prBatchFiles      `json:"files"`
	Comments       prBatchComments   `json:"comments"`

	// Persistent scalar fields — see prNodeFragment comment. Always
	// populated from GitHub as long as the PR exists, even after the
	// branch/fork is deleted.
	HeadRefName string `json:"headRefName"`
	HeadRefOid  string `json:"headRefOid"`
	BaseRefName string `json:"baseRefName"`
	BaseRefOid  string `json:"baseRefOid"`

	// Pointer-valued. Null if the branch/fork was deleted. Used only for
	// the head/base repository (fork-source) snapshot which has no
	// persistent-scalar equivalent.
	HeadRepository *prBatchRepo `json:"headRepository"`
	BaseRepository *prBatchRepo `json:"baseRepository"`
}

type prBatchUser struct {
	Typename   string `json:"__typename"`
	ID         string `json:"id"`
	Login      string `json:"login"`
	DatabaseID int64  `json:"databaseId"`
	AvatarURL  string `json:"avatarUrl"`
	URL        string `json:"url"`
	Name       string `json:"name,omitempty"`
	Email      string `json:"email,omitempty"`
}

type prBatchPageInfo struct {
	HasNextPage bool   `json:"hasNextPage"`
	EndCursor   string `json:"endCursor"`
}

// stalled reports a page that cannot be advanced from: it has a next page
// and its cursor is empty or is sent, the cursor this page was asked with.
// Every cursor loop calls it before taking EndCursor
// (TestEveryCursorAdvanceChecksForAStall): an empty cursor restarts the
// listing at its first page and a repeated one asks for the same page, both
// without end.
func (pi prBatchPageInfo) stalled(sent string) error {
	if !pi.HasNextPage {
		return nil
	}
	if pi.EndCursor == "" {
		return fmt.Errorf("%w: hasNextPage with an empty endCursor", platform.ErrCursorStalled)
	}
	if pi.EndCursor == sent {
		return fmt.Errorf("%w: hasNextPage with the cursor that was sent", platform.ErrCursorStalled)
	}
	return nil
}

// prBatchLabels deliberately omits databaseId. GitHub's GraphQL Label
// type exposes only the global node ID — there's no databaseId field
// (REST returns one, but it's a backwards-compat REST-only artifact).
// Mapping consequence: PullRequestLabel.PlatformID is 0 on the GraphQL
// path. The shadow-diff harness will surface this as a content
// mismatch on aveloxis_data.pull_request_labels.platform_label_id;
// it's a known parity gap, not a regression.
type prBatchLabels struct {
	Nodes nodes[struct {
		ID          string `json:"id"`
		Name        string `json:"name"`
		Color       string `json:"color"`
		Description string `json:"description"`
		IsDefault   bool   `json:"isDefault"`
	}] `json:"nodes"`
	PageInfo prBatchPageInfo `json:"pageInfo"`
}

type prBatchUserConn struct {
	Nodes    nodes[prBatchUser] `json:"nodes"`
	PageInfo prBatchPageInfo    `json:"pageInfo"`
}

type prBatchReviewReqs struct {
	Nodes nodes[struct {
		RequestedReviewer *prBatchUser `json:"requestedReviewer"`
	}] `json:"nodes"`
	PageInfo prBatchPageInfo `json:"pageInfo"`
}

type prBatchReviews struct {
	Nodes    nodes[prBatchReviewNode] `json:"nodes"`
	PageInfo prBatchPageInfo          `json:"pageInfo"`
}

// prBatchReviewNode carries everything we need from a PullRequestReview
// GraphQL node: review metadata + body. Inline review comments are NOT
// fetched via GraphQL — GitHub's GraphQL `PullRequestReviewComment` type
// does not expose the `side` / `startSide` fields the REST schema carries,
// and deriving them from `line`/`originalLine` is not bijective with
// REST's values on context-line comments. Phase 4 keeps the repo-wide
// REST `/pulls/comments` endpoint running (via `ListReviewComments`) so
// `review_comments.pr_cmt_side` / `pr_cmt_start_side` stay populated and
// the phase-4 shadow-diff has clean comparability against the REST shadow.
type prBatchReviewNode struct {
	DatabaseID        int64        `json:"databaseId"`
	ID                string       `json:"id"`
	State             string       `json:"state"`
	Body              string       `json:"body"`
	SubmittedAt       time.Time    `json:"submittedAt"`
	AuthorAssociation string       `json:"authorAssociation"`
	URL               string       `json:"url"`
	Author            *prBatchUser `json:"author"`
	Commit            *struct {
		OID string `json:"oid"`
	} `json:"commit"`
}

// prBatchComments decodes the PullRequest.comments connection (conversation
// comments — NOT inline review comments). On GitHub these are IssueComment
// nodes, identical in shape to Issue.comments. Mapped to MessageWithRef
// with a PRRef so the staged collector writes to pull_request_message_ref.
type prBatchComments struct {
	Nodes nodes[struct {
		DatabaseID        int64        `json:"databaseId"`
		ID                string       `json:"id"`
		Body              string       `json:"body"`
		CreatedAt         time.Time    `json:"createdAt"`
		UpdatedAt         time.Time    `json:"updatedAt"`
		URL               string       `json:"url"`
		AuthorAssociation string       `json:"authorAssociation"`
		Author            *prBatchUser `json:"author"`
	}] `json:"nodes"`
	PageInfo prBatchPageInfo `json:"pageInfo"`
}

type prBatchCommits struct {
	Nodes nodes[struct {
		Commit struct {
			ID            string    `json:"id"`
			OID           string    `json:"oid"`
			Message       string    `json:"message"`
			CommittedDate time.Time `json:"committedDate"`
			Author        struct {
				Email string       `json:"email"`
				Name  string       `json:"name"`
				Date  time.Time    `json:"date"`
				User  *prBatchUser `json:"user"`
			} `json:"author"`
		} `json:"commit"`
	}] `json:"nodes"`
	PageInfo prBatchPageInfo `json:"pageInfo"`
}

type prBatchFiles struct {
	Nodes nodes[struct {
		Path      string `json:"path"`
		Additions int    `json:"additions"`
		Deletions int    `json:"deletions"`
	}] `json:"nodes"`
	PageInfo prBatchPageInfo `json:"pageInfo"`
}

type prBatchRepo struct {
	DatabaseID    int64  `json:"databaseId"`
	ID            string `json:"id"`
	NameWithOwner string `json:"nameWithOwner"`
	Name          string `json:"name"`
	IsPrivate     bool   `json:"isPrivate"`
	Owner         *struct {
		Typename   string `json:"__typename"`
		ID         string `json:"id"` // v0.27.106 — selected since v0.27.103; was decoded nowhere
		Login      string `json:"login"`
		DatabaseID int64  `json:"databaseId"`
	} `json:"owner"`
}

// --- mapping to collector model types ---------------------------------

// mapPRNodeToStagedPR converts a decoded GraphQL PR node into the
// collector's StagedPR envelope. Field-for-field, the output must match
// what the REST path produces so the equivalence test shows zero
// content-level deltas on the intersection.
func mapPRNodeToStagedPR(n *prBatchPRNode, number int) StagedPR {
	pr := model.PullRequest{
		PlatformSrcID:     n.DatabaseID,
		NodeID:            n.ID,
		Number:            n.Number,
		URL:               n.URL,
		HTMLURL:           n.URL, // GraphQL conflates these; REST has both
		DiffURL:           diffURL(n.URL),
		Title:             n.Title,
		Body:              n.Body,
		State:             mapPRState(n.State, n.MergedAt),
		Locked:            n.Locked,
		CreatedAt:         n.CreatedAt,
		UpdatedAt:         n.UpdatedAt,
		ClosedAt:          n.ClosedAt,
		MergedAt:          n.MergedAt,
		AuthorAssociation: n.AuthorAssociation,
	}
	if n.Number == 0 {
		pr.Number = number
	}
	if n.MergeCommit != nil {
		pr.MergeCommitSHA = n.MergeCommit.OID
	}
	if n.Author != nil {
		pr.AuthorRef = userRefFromGraphQL(n.Author)
	}
	pr.Origin = model.DataOrigin{
		ToolSource: "aveloxis",
		DataSource: "GitHub GraphQL (pr batch)",
	}

	staged := StagedPR{PR: pr}

	for _, l := range n.Labels.Nodes {
		// PlatformID stays 0 — GitHub's GraphQL Label has no databaseId.
		// See prBatchLabels comment for the parity-gap rationale.
		staged.Labels = append(staged.Labels, model.PullRequestLabel{
			NodeID:      l.ID,
			Name:        l.Name,
			Description: l.Description,
			Color:       l.Color,
			IsDefault:   l.IsDefault,
			Origin:      pr.Origin,
		})
	}

	for _, a := range n.Assignees.Nodes {
		staged.Assignees = append(staged.Assignees, model.PullRequestAssignee{
			PlatformSrcID: a.DatabaseID,
			UserRef:       userRefFromGraphQL(&a),
			Origin:        pr.Origin,
		})
	}

	for _, r := range n.ReviewRequests.Nodes {
		if r.RequestedReviewer == nil {
			continue
		}
		staged.Reviewers = append(staged.Reviewers, model.PullRequestReviewer{
			PlatformSrcID: r.RequestedReviewer.DatabaseID,
			UserRef:       userRefFromGraphQL(r.RequestedReviewer),
			Origin:        pr.Origin,
		})
	}

	for _, rv := range n.Reviews.Nodes {
		review := model.PullRequestReview{
			// PlatformID is an FK to the platform table (1=GitHub, 2=GitLab,
			// 3=GenericGit). Leaving it 0 would FK-violate the reviews
			// upsert and silently drop every review from the DB —
			// exactly what the v0.18.1 phase 1 first run did.
			PlatformID:        model.PlatformGitHub,
			PlatformReviewID:  rv.DatabaseID,
			NodeID:            rv.ID,
			State:             rv.State,
			Body:              rv.Body,
			SubmittedAt:       rv.SubmittedAt,
			AuthorAssociation: rv.AuthorAssociation,
			HTMLURL:           rv.URL,
			Origin:            pr.Origin,
		}
		if rv.Author != nil {
			review.AuthorRef = userRefFromGraphQL(rv.Author)
		}
		if rv.Commit != nil {
			review.CommitID = rv.Commit.OID
		}
		staged.Reviews = append(staged.Reviews, review)
	}

	for _, c := range n.Commits.Nodes {
		cm := model.PullRequestCommit{
			SHA:         c.Commit.OID,
			NodeID:      c.Commit.ID,
			Message:     c.Commit.Message,
			AuthorEmail: c.Commit.Author.Email,
			Timestamp:   c.Commit.CommittedDate,
			Origin:      pr.Origin,
		}
		if c.Commit.Author.User != nil {
			cm.AuthorRef = userRefFromGraphQL(c.Commit.Author.User)
			// The User object on a commit does not carry email (GraphQL
			// splits "author identity" from "GitHub user"), so re-copy
			// the raw email to stay in sync with what REST provides.
			cm.AuthorRef.Email = c.Commit.Author.Email
			if cm.AuthorRef.Name == "" {
				cm.AuthorRef.Name = c.Commit.Author.Name
			}
		} else {
			// No linked GitHub user (anonymous commit). Preserve raw
			// name/email so contributor resolution can still try.
			cm.AuthorRef = model.UserRef{
				Name:  c.Commit.Author.Name,
				Email: c.Commit.Author.Email,
			}
		}
		staged.Commits = append(staged.Commits, cm)
	}

	for _, f := range n.Files.Nodes {
		staged.Files = append(staged.Files, model.PullRequestFile{
			Path:      f.Path,
			Additions: f.Additions,
			Deletions: f.Deletions,
			Origin:    pr.Origin,
		})
	}

	// Always emit head/base meta from the persistent scalar fields. The
	// REST path's pull_request_meta table has exactly head+base rows per
	// PR (2× row count); matching that parity requires we never skip meta
	// emission just because the live branch pointer went null.
	if n.HeadRefName != "" || n.HeadRefOid != "" {
		staged.MetaHead = &model.PullRequestMeta{
			HeadOrBase: "head",
			Ref:        n.HeadRefName,
			SHA:        n.HeadRefOid,
			Origin:     pr.Origin,
		}
		// REST parity (v0.26.4): meta_label is "owner:branch". The
		// owner comes from the head repository, so a DELETED fork (nil
		// repository) leaves the label empty. KNOWN, ACCEPTED GAP
		// (measured 2026-07-10: 119 of 5,263 labels on augur): REST
		// stores the label string ON THE PR ITSELF, so it survives
		// fork deletion — GraphQL cannot reconstruct the owner from a
		// null repository. The honest NULL is preferred over caching
		// a value we cannot verify (same class as null authors for
		// deleted users). Documented in
		// docs/architecture/column-mapping.md.
		if n.HeadRepository != nil && n.HeadRefName != "" {
			if owner := ownerFromNameWithOwner(n.HeadRepository.NameWithOwner); owner != "" {
				staged.MetaHead.Label = owner + ":" + n.HeadRefName
				staged.MetaHead.AuthorRef = metaOwnerRefFromGraphQL(n.HeadRepository, owner)
			}
		}
	}
	if n.BaseRefName != "" || n.BaseRefOid != "" {
		staged.MetaBase = &model.PullRequestMeta{
			HeadOrBase: "base",
			Ref:        n.BaseRefName,
			SHA:        n.BaseRefOid,
			Origin:     pr.Origin,
		}
		if n.BaseRepository != nil && n.BaseRefName != "" {
			if owner := ownerFromNameWithOwner(n.BaseRepository.NameWithOwner); owner != "" {
				staged.MetaBase.Label = owner + ":" + n.BaseRefName
				staged.MetaBase.AuthorRef = metaOwnerRefFromGraphQL(n.BaseRepository, owner)
			}
		}
	}

	if n.HeadRepository != nil {
		staged.RepoHead = repoFromGraphQL(n.HeadRepository, "head", pr.Origin)
	}
	if n.BaseRepository != nil {
		staged.RepoBase = repoFromGraphQL(n.BaseRepository, "base", pr.Origin)
	}

	// PR conversation comments: IssueComment nodes on the PullRequest.
	// Each becomes one message + one pull_request_message_ref row.
	// PRRef.PlatformPRNumber ties the comment back to the parent PR
	// without relying on the local pull_request_id serial, same contract
	// as the REST ListIssueComments path.
	for _, c := range n.Comments.Nodes {
		msg := model.Message{
			PlatformMsgID: c.DatabaseID,
			PlatformID:    model.PlatformGitHub,
			NodeID:        c.ID,
			Text:          c.Body,
			Timestamp:     c.CreatedAt,
		}
		if c.Author != nil {
			msg.AuthorRef = userRefFromGraphQL(c.Author)
		}
		msg.Origin = pr.Origin
		staged.Comments = append(staged.Comments, platform.MessageWithRef{
			Message: msg,
			PRRef: &model.PullRequestMessageRef{
				PlatformSrcID:    c.DatabaseID,
				PlatformNodeID:   c.ID,
				PlatformPRNumber: pr.Number,
			},
		})
	}

	return staged
}

// mapPRState turns GraphQL's state enum (OPEN/CLOSED/MERGED) into the
// lowercase string the existing schema stores. MERGED dominates CLOSED
// when mergedAt is set; GraphQL returns the right enum but we re-check
// because REST mapping did, and parity matters.
func mapPRState(state string, mergedAt *time.Time) string {
	if mergedAt != nil {
		return "merged"
	}
	return strings.ToLower(state)
}

// userRefFromGraphQL builds a model.UserRef from a GraphQL author object.
// The __typename distinguishes User / Bot / Organization so contributor
// resolution can dedupe bot accounts the same way REST does (via the
// "type" field on /users/{login}).
//
// The actor selections fetch databaseId for every account type whose number
// is a GitHub user number: User, Bot and Organization (review 17, R17-7).
// Two actor types stay login-only on purpose, and their references carry no
// number: EnterpriseUserAccount has no databaseId in the schema, and a
// Mannequin (a placeholder for imported history) has one whose number space
// was not verified against the user numbers the derived contributor ids are
// made from. A login-only reference is resolved by its login, only to a row
// the login rules let it reach.
func userRefFromGraphQL(u *prBatchUser) model.UserRef {
	if u == nil {
		return model.UserRef{}
	}
	t := "User"
	if u.Typename != "" {
		t = u.Typename
	}
	return model.UserRef{
		PlatformID: u.DatabaseID,
		Login:      u.Login,
		Name:       u.Name,
		Email:      u.Email,
		AvatarURL:  u.AvatarURL,
		URL:        u.URL,
		// v0.27.103: u.ID was decoded since v0.18.1 and dropped here,
		// leaving contributor_identities.node_id dark on the whole
		// GraphQL rail (26% fill = REST-era rows only). REST's
		// ghUserToRef always mapped it.
		NodeID: u.ID,
		Type:   t,
	}
}

// diffURL synthesizes REST's pr_diff_url from the PR's html URL —
// GraphQL exposes no diff_url field, but GitHub's diff endpoint is
// always the PR page + ".diff" (v0.26.4 parity fix).
func diffURL(htmlURL string) string {
	if htmlURL == "" {
		return ""
	}
	return htmlURL + ".diff"
}

// ownerFromNameWithOwner extracts the owner login from a GraphQL
// nameWithOwner ("owner/repo"). Used to synthesize REST's head/base
// meta_label ("owner:branch") which GraphQL does not provide directly
// (v0.26.4 parity fix).
func ownerFromNameWithOwner(nwo string) string {
	i := strings.Index(nwo, "/")
	if i <= 0 {
		return ""
	}
	return nwo[:i]
}

func repoFromGraphQL(r *prBatchRepo, headOrBase string, origin model.DataOrigin) *model.PullRequestRepo {
	out := &model.PullRequestRepo{
		HeadOrBase:   headOrBase,
		SrcRepoID:    r.DatabaseID,
		SrcNodeID:    r.ID,
		RepoName:     r.Name,
		RepoFullName: r.NameWithOwner,
		Private:      r.IsPrivate,
		Origin:       origin,
	}
	// v0.27.104: the query has selected owner{login databaseId __typename}
	// since v0.18.1 — mapping it enables pr_cntrb_id resolution.
	if ref, ok := ownerRefFromGraphQL(r); ok {
		out.OwnerRef = ref
	}
	return out
}

// ownerRefFromGraphQL is the reference to a repository's owner as the
// query fetched it: the login WITH the owner's databaseId, node id and
// type. ONE spelling, for the two rows of a pull request that name the
// owner (the repo row and the meta row), so that both resolve to one
// contributor. False when the node has no owner object.
func ownerRefFromGraphQL(r *prBatchRepo) (model.UserRef, bool) {
	if r == nil || r.Owner == nil {
		return model.UserRef{}, false
	}
	ownerType := r.Owner.Typename
	if ownerType == "" {
		ownerType = "User"
	}
	return model.UserRef{
		PlatformID: r.Owner.DatabaseID,
		Login:      r.Owner.Login,
		NodeID:     r.Owner.ID, // v0.27.106 (PR #184) — close the owner-sourced node_id gap
		Type:       ownerType,
	}, true
}

// metaOwnerRefFromGraphQL is the owner reference of a head or base meta
// row, for the owner name the row's label was built from. A login is not an
// identity (docs/architecture/contributor-resolution.md, "Login is not
// identity"): the reference was the name alone, although the same query
// had fetched the owner's number, so the resolver gave the meta row to
// whichever contributor held that login while the repo row of the same
// pull request went by the number. It is the repo row's reference now
// (ownerRefFromGraphQL). The name alone remains only when the node carries
// no owner object, or one under another login than the label names: no
// number is given to a name it was not fetched for.
func metaOwnerRefFromGraphQL(r *prBatchRepo, owner string) model.UserRef {
	if ref, ok := ownerRefFromGraphQL(r); ok && ref.Login == owner {
		return ref
	}
	return model.UserRef{Login: owner}
}

// paginateOversizedChildren is invoked for every PR after the main batch
// query. For each connection whose pageInfo.HasNextPage is true, it fires
// follow-up GraphQL queries (one connection per query) until the
// connection is exhausted.
//
// Kept as a separate pass rather than interleaved with the main query
// because (a) the common case is zero oversized connections — a nop; and
// (b) when it does fire, each follow-up is cheap (~2 points) so the
// overhead of a separate query is negligible.
//
// Every child walk (the seven here and the issue listing's three) returns
// its items only when it walked every page to hasNextPage false. On any
// error it returns none: its callers discard them, and a prefix is not the
// set (L19). It does not prove each page whole: a null element of a page's
// nodes is dropped (hidden nodes, by design) and a page whose nodes are null
// beside a per-path error reads as empty (worklist §17 item 16).
func (c *Client) paginateOversizedChildren(ctx context.Context, owner, repo string, number int, n *prBatchPRNode, staged *StagedPR) error {
	if n.Commits.PageInfo.HasNextPage {
		extra, err := c.paginatePRCommits(ctx, owner, repo, number, n.Commits.PageInfo.EndCursor, staged.PR.Origin)
		if err != nil {
			return err
		}
		staged.Commits = append(staged.Commits, extra...)
	}
	if n.Files.PageInfo.HasNextPage {
		extra, err := c.paginatePRFiles(ctx, owner, repo, number, n.Files.PageInfo.EndCursor, staged.PR.Origin)
		if err != nil {
			return err
		}
		staged.Files = append(staged.Files, extra...)
	}
	if n.Reviews.PageInfo.HasNextPage {
		extra, err := c.paginatePRReviews(ctx, owner, repo, number, n.Reviews.PageInfo.EndCursor, staged.PR.Origin)
		if err != nil {
			return err
		}
		staged.Reviews = append(staged.Reviews, extra...)
	}
	if n.Labels.PageInfo.HasNextPage {
		extra, err := c.paginatePRLabels(ctx, owner, repo, number, n.Labels.PageInfo.EndCursor, staged.PR.Origin)
		if err != nil {
			return err
		}
		staged.Labels = append(staged.Labels, extra...)
	}
	if n.Assignees.PageInfo.HasNextPage {
		extra, err := c.paginatePRAssignees(ctx, owner, repo, number, n.Assignees.PageInfo.EndCursor, staged.PR.Origin)
		if err != nil {
			return err
		}
		staged.Assignees = append(staged.Assignees, extra...)
	}
	if n.ReviewRequests.PageInfo.HasNextPage {
		extra, err := c.paginatePRReviewers(ctx, owner, repo, number, n.ReviewRequests.PageInfo.EndCursor, staged.PR.Origin)
		if err != nil {
			return err
		}
		staged.Reviewers = append(staged.Reviewers, extra...)
	}
	if n.Comments.PageInfo.HasNextPage {
		extra, err := c.paginatePRComments(ctx, owner, repo, number, n.Comments.PageInfo.EndCursor, staged.PR.Origin)
		if err != nil {
			return err
		}
		staged.Comments = append(staged.Comments, extra...)
	}
	return nil
}

// nullWalkPage is the error of a child walk whose page came back with a null
// where the item (pullRequest, issue) or its connection should be, most
// often beside a per-path error the parser logged and tolerated (0.30.3).
// Decoded into value structs, that null was zero nodes and no next page, so
// the walk returned the pages it had read as the whole connection, and for
// labels, assignees and reviewers the store replaced the stored set with
// them. It wraps platform.ErrTransient: the PR batch's subdivision then
// retries smaller and at size 1 rescues the pull request through REST
// (fetchPRBatchOneREST); the issue listing fails and its window is listed
// again. The one spelling for all ten walks (SR-17).
func nullWalkPage(item string, number int, conn string, itemNull bool) error {
	part := conn
	if itemNull {
		part = item
	}
	return fmt.Errorf("%w: graphql %s walk of %s #%d: a page came back with %s null, so the pages read are not the whole connection",
		platform.ErrTransient, conn, item, number, part)
}

// nullListingPage is nullWalkPage for the repository-wide listings
// (0.30.3 round 1, A1): a page whose issues or pullRequests connection came
// back null under an answered repository. Decoded into a value struct it
// ended the listing there as complete. The same wrap. On the issue half the
// staged collector stages the pages read and fails the job (the window is
// listed again), or, with none read, falls back to REST. On the pull request
// half the error carries ErrPullRequestsNotListed (ListIssuesAndPRs): the
// pages read are dropped and the pull requests are listed through REST, and
// the job goes on.
func nullListingPage(conn string) error {
	return fmt.Errorf("%w: graphql %s listing: a page came back with repository.%s null, so the pages read are not the listing",
		platform.ErrTransient, conn, conn)
}

// paginatePRCommits follows the commits connection cursor until exhausted,
// accumulating every page into one slice. The returned slice is appended
// to whatever the initial batch query produced.
func (c *Client) paginatePRCommits(ctx context.Context, owner, repo string, number int, cursor string, origin model.DataOrigin) ([]model.PullRequestCommit, error) {
	query := `query PagPRCommits($owner: String!, $repo: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      commits(first: 100, after: $after) {
        nodes { commit {
          id oid message committedDate
          author { email name date user { databaseId login avatarUrl url name email } }
        } }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}`
	var out []model.PullRequestCommit
	for {
		vars := map[string]any{"owner": owner, "repo": repo, "number": number, "after": cursor}
		var resp struct {
			Repository struct {
				PullRequest *struct {
					Commits *prBatchCommits `json:"commits"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := c.http.GraphQL(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		pr := resp.Repository.PullRequest
		if pr == nil || pr.Commits == nil {
			return nil, nullWalkPage("pullRequest", number, "commits", pr == nil)
		}
		for _, c := range pr.Commits.Nodes {
			cm := model.PullRequestCommit{
				SHA:         c.Commit.OID,
				NodeID:      c.Commit.ID,
				Message:     c.Commit.Message,
				AuthorEmail: c.Commit.Author.Email,
				Timestamp:   c.Commit.CommittedDate,
				Origin:      origin,
			}
			if c.Commit.Author.User != nil {
				cm.AuthorRef = userRefFromGraphQL(c.Commit.Author.User)
				cm.AuthorRef.Email = c.Commit.Author.Email
				if cm.AuthorRef.Name == "" {
					cm.AuthorRef.Name = c.Commit.Author.Name
				}
			} else {
				cm.AuthorRef = model.UserRef{Name: c.Commit.Author.Name, Email: c.Commit.Author.Email}
			}
			out = append(out, cm)
		}
		pi := pr.Commits.PageInfo
		if !pi.HasNextPage {
			return out, nil
		}
		if err := pi.stalled(cursor); err != nil {
			return nil, err
		}
		cursor = pi.EndCursor
	}
}

func (c *Client) paginatePRFiles(ctx context.Context, owner, repo string, number int, cursor string, origin model.DataOrigin) ([]model.PullRequestFile, error) {
	query := `query PagPRFiles($owner: String!, $repo: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      files(first: 100, after: $after) {
        nodes { path additions deletions }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}`
	var out []model.PullRequestFile
	for {
		vars := map[string]any{"owner": owner, "repo": repo, "number": number, "after": cursor}
		var resp struct {
			Repository struct {
				PullRequest *struct {
					Files *prBatchFiles `json:"files"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := c.http.GraphQL(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		pr := resp.Repository.PullRequest
		if pr == nil || pr.Files == nil {
			return nil, nullWalkPage("pullRequest", number, "files", pr == nil)
		}
		for _, f := range pr.Files.Nodes {
			out = append(out, model.PullRequestFile{
				Path:      f.Path,
				Additions: f.Additions,
				Deletions: f.Deletions,
				Origin:    origin,
			})
		}
		pi := pr.Files.PageInfo
		if !pi.HasNextPage {
			return out, nil
		}
		if err := pi.stalled(cursor); err != nil {
			return nil, err
		}
		cursor = pi.EndCursor
	}
}

func (c *Client) paginatePRReviews(ctx context.Context, owner, repo string, number int, cursor string, origin model.DataOrigin) ([]model.PullRequestReview, error) {
	query := `query PagPRReviews($owner: String!, $repo: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      reviews(first: 100, after: $after) {
        nodes {
          databaseId id state body submittedAt authorAssociation url
          author { __typename login ... on User { id databaseId avatarUrl url } ... on Bot { id databaseId avatarUrl url } ... on Organization { id databaseId avatarUrl url } }
          commit { oid }
        }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}`
	var out []model.PullRequestReview
	for {
		vars := map[string]any{"owner": owner, "repo": repo, "number": number, "after": cursor}
		var resp struct {
			Repository struct {
				PullRequest *struct {
					Reviews *prBatchReviews `json:"reviews"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := c.http.GraphQL(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		pr := resp.Repository.PullRequest
		if pr == nil || pr.Reviews == nil {
			return nil, nullWalkPage("pullRequest", number, "reviews", pr == nil)
		}
		for _, rv := range pr.Reviews.Nodes {
			r := model.PullRequestReview{
				PlatformID:        model.PlatformGitHub, // FK to platforms — see mapPRNodeToStagedPR for why required
				PlatformReviewID:  rv.DatabaseID,
				NodeID:            rv.ID,
				State:             rv.State,
				Body:              rv.Body,
				SubmittedAt:       rv.SubmittedAt,
				AuthorAssociation: rv.AuthorAssociation,
				HTMLURL:           rv.URL,
				Origin:            origin,
			}
			if rv.Author != nil {
				r.AuthorRef = userRefFromGraphQL(rv.Author)
			}
			if rv.Commit != nil {
				r.CommitID = rv.Commit.OID
			}
			out = append(out, r)
		}
		pi := pr.Reviews.PageInfo
		if !pi.HasNextPage {
			return out, nil
		}
		if err := pi.stalled(cursor); err != nil {
			return nil, err
		}
		cursor = pi.EndCursor
	}
}

func (c *Client) paginatePRLabels(ctx context.Context, owner, repo string, number int, cursor string, origin model.DataOrigin) ([]model.PullRequestLabel, error) {
	query := `query PagPRLabels($owner: String!, $repo: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      labels(first: 100, after: $after) {
        nodes { id name color description isDefault }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}`
	var out []model.PullRequestLabel
	for {
		vars := map[string]any{"owner": owner, "repo": repo, "number": number, "after": cursor}
		var resp struct {
			Repository struct {
				PullRequest *struct {
					Labels *prBatchLabels `json:"labels"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := c.http.GraphQL(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		pr := resp.Repository.PullRequest
		if pr == nil || pr.Labels == nil {
			return nil, nullWalkPage("pullRequest", number, "labels", pr == nil)
		}
		for _, l := range pr.Labels.Nodes {
			// PlatformID stays 0 — see prBatchLabels comment.
			out = append(out, model.PullRequestLabel{
				NodeID:      l.ID,
				Name:        l.Name,
				Description: l.Description,
				Color:       l.Color,
				IsDefault:   l.IsDefault,
				Origin:      origin,
			})
		}
		pi := pr.Labels.PageInfo
		if !pi.HasNextPage {
			return out, nil
		}
		if err := pi.stalled(cursor); err != nil {
			return nil, err
		}
		cursor = pi.EndCursor
	}
}

func (c *Client) paginatePRAssignees(ctx context.Context, owner, repo string, number int, cursor string, origin model.DataOrigin) ([]model.PullRequestAssignee, error) {
	query := `query PagPRAssignees($owner: String!, $repo: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      assignees(first: 100, after: $after) {
        nodes { id databaseId login avatarUrl url name email }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}`
	var out []model.PullRequestAssignee
	for {
		vars := map[string]any{"owner": owner, "repo": repo, "number": number, "after": cursor}
		var resp struct {
			Repository struct {
				PullRequest *struct {
					Assignees *prBatchUserConn `json:"assignees"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := c.http.GraphQL(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		pr := resp.Repository.PullRequest
		if pr == nil || pr.Assignees == nil {
			return nil, nullWalkPage("pullRequest", number, "assignees", pr == nil)
		}
		for _, a := range pr.Assignees.Nodes {
			out = append(out, model.PullRequestAssignee{
				PlatformSrcID: a.DatabaseID,
				UserRef:       userRefFromGraphQL(&a),
				Origin:        origin,
			})
		}
		pi := pr.Assignees.PageInfo
		if !pi.HasNextPage {
			return out, nil
		}
		if err := pi.stalled(cursor); err != nil {
			return nil, err
		}
		cursor = pi.EndCursor
	}
}

func (c *Client) paginatePRReviewers(ctx context.Context, owner, repo string, number int, cursor string, origin model.DataOrigin) ([]model.PullRequestReviewer, error) {
	query := `query PagPRReviewers($owner: String!, $repo: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      reviewRequests(first: 100, after: $after) {
        nodes { requestedReviewer { __typename ... on User { id databaseId login avatarUrl url } ... on Bot { id databaseId login avatarUrl url } } }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}`
	var out []model.PullRequestReviewer
	for {
		vars := map[string]any{"owner": owner, "repo": repo, "number": number, "after": cursor}
		var resp struct {
			Repository struct {
				PullRequest *struct {
					ReviewRequests *prBatchReviewReqs `json:"reviewRequests"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := c.http.GraphQL(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		pr := resp.Repository.PullRequest
		if pr == nil || pr.ReviewRequests == nil {
			return nil, nullWalkPage("pullRequest", number, "reviewRequests", pr == nil)
		}
		for _, r := range pr.ReviewRequests.Nodes {
			if r.RequestedReviewer == nil {
				continue
			}
			out = append(out, model.PullRequestReviewer{
				PlatformSrcID: r.RequestedReviewer.DatabaseID,
				// v0.27.112 (wrongly-suppressed Copilot finding): the
				// initial-page path mapped UserRef; this pagination path
				// dropped it, so reviewers past the first page lost
				// contributor identity.
				UserRef: userRefFromGraphQL(r.RequestedReviewer),
				Origin:  origin,
			})
		}
		pi := pr.ReviewRequests.PageInfo
		if !pi.HasNextPage {
			return out, nil
		}
		if err := pi.stalled(cursor); err != nil {
			return nil, err
		}
		cursor = pi.EndCursor
	}
}

// paginatePRComments follows the PR.comments connection (conversation
// comments — the equivalent of REST's /issues/{n}/comments). Each comment
// lands in aveloxis_data.messages via the staged collector, paired with a
// PullRequestMessageRef so it joins back to the PR.
func (c *Client) paginatePRComments(ctx context.Context, owner, repo string, number int, cursor string, origin model.DataOrigin) ([]platform.MessageWithRef, error) {
	query := `query PagPRComments($owner: String!, $repo: String!, $number: Int!, $after: String) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      comments(first: 100, after: $after) {
        nodes {
          databaseId id body createdAt updatedAt url authorAssociation
          author { __typename login ... on User { id databaseId avatarUrl url name email } ... on Bot { id databaseId avatarUrl url } ... on Organization { id databaseId avatarUrl url } }
        }
        pageInfo { hasNextPage endCursor }
      }
    }
  }
}`
	var out []platform.MessageWithRef
	for {
		vars := map[string]any{"owner": owner, "repo": repo, "number": number, "after": cursor}
		var resp struct {
			Repository struct {
				PullRequest *struct {
					Comments *prBatchComments `json:"comments"`
				} `json:"pullRequest"`
			} `json:"repository"`
		}
		if err := c.http.GraphQL(ctx, query, vars, &resp); err != nil {
			return nil, err
		}
		pr := resp.Repository.PullRequest
		if pr == nil || pr.Comments == nil {
			return nil, nullWalkPage("pullRequest", number, "comments", pr == nil)
		}
		for _, cm := range pr.Comments.Nodes {
			msg := model.Message{
				PlatformMsgID: cm.DatabaseID,
				PlatformID:    model.PlatformGitHub,
				NodeID:        cm.ID,
				Text:          cm.Body,
				Timestamp:     cm.CreatedAt,
				Origin:        origin,
			}
			if cm.Author != nil {
				msg.AuthorRef = userRefFromGraphQL(cm.Author)
			}
			out = append(out, platform.MessageWithRef{
				Message: msg,
				PRRef: &model.PullRequestMessageRef{
					PlatformSrcID:    cm.DatabaseID,
					PlatformNodeID:   cm.ID,
					PlatformPRNumber: number,
				},
			})
		}
		pi := pr.Comments.PageInfo
		if !pi.HasNextPage {
			return out, nil
		}
		if err := pi.stalled(cursor); err != nil {
			return nil, err
		}
		cursor = pi.EndCursor
	}
}
