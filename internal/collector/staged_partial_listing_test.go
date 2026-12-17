// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// listingFakeClient answers the unified issue+PR listing with batch and err.
type listingFakeClient struct {
	platform.Client
	batch *platform.IssueAndPRBatch
	err   error
}

func (f *listingFakeClient) ListIssuesAndPRs(context.Context, string, string, time.Time) (*platform.IssueAndPRBatch, error) {
	return f.batch, f.err
}

func partialListingCollector(batch *platform.IssueAndPRBatch, err error) (*StagedCollector, *bytes.Buffer) {
	var logs bytes.Buffer
	return &StagedCollector{
		client:      &listingFakeClient{batch: batch, err: err},
		listingMode: "graphql",
		logger:      slog.New(slog.NewTextHandler(&logs, nil)),
	}, &logs
}

// A unified listing that errors after it returned some items hands the
// caller a PREFIX. collectIssues and collectPRs take a non-nil slice as the
// whole window (no REST listing runs), so the error has to reach the job's
// result: otherwise the job succeeds, last_collected advances and the items
// past the error are never listed by an incremental run (0.29.334; the REST
// listing's rule since 0.29.12). The prefix is still staged.
func TestAPartialUnifiedListingFailsTheJobAndKeepsItsPrefix(t *testing.T) {
	cause := fmt.Errorf("issues page 3: %w", platform.ErrTransient)
	for name, batch := range map[string]*platform.IssueAndPRBatch{
		"issues and pull requests": {
			Issues:       []model.Issue{{Number: 1}, {Number: 2}},
			PullRequests: []model.PullRequest{{Number: 3}},
		},
		"issues only": {Issues: []model.Issue{{Number: 1}}},
		"pull requests only": {
			PullRequests: []model.PullRequest{{Number: 3}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			sc, logs := partialListingCollector(batch, cause)
			result := &CollectResult{}
			pre := sc.preEnumerateIfGraphQL(context.Background(), "o", "r", time.Time{}, result)

			if len(pre.issues) != len(batch.Issues) || len(pre.prs) != len(batch.PullRequests) {
				t.Errorf("the prefix was not kept: %d issues and %d pull requests returned, want %d and %d",
					len(pre.issues), len(pre.prs), len(batch.Issues), len(batch.PullRequests))
			}
			if len(result.Errors) != 1 || !errors.Is(result.Errors[0], cause) {
				t.Fatalf("the job's errors are %v; want the listing's error, so the job fails and the window is listed again", result.Errors)
			}
			if !errors.Is(result.Errors[0], platform.ErrTransient) {
				t.Errorf("the recorded error lost its class: %v", result.Errors[0])
			}
			if !strings.Contains(logs.String(), "level=WARN") {
				t.Errorf("a partial listing logs no WARN:\n%s", logs.String())
			}
		})
	}
}

// The cases that must NOT fail the job. A listing that failed before it
// returned anything falls back to the REST listings, which are complete; a
// complete listing, empty or not, is a success; a shutdown records nothing.
func TestAUnifiedListingThatIsCompleteOrWhollyFailedRecordsNoError(t *testing.T) {
	stopped, stop := context.WithCancel(context.Background())
	stop()
	for name, tc := range map[string]struct {
		ctx       context.Context
		batch     *platform.IssueAndPRBatch
		err       error
		wantNil   bool // the caller falls back to the REST listings
		wantCount int
	}{
		"complete":                     {context.Background(), &platform.IssueAndPRBatch{Issues: []model.Issue{{Number: 1}}}, nil, false, 1},
		"complete and empty":           {context.Background(), &platform.IssueAndPRBatch{}, nil, false, 0},
		"failed with nothing returned": {context.Background(), &platform.IssueAndPRBatch{}, fmt.Errorf("page 1: %w", platform.ErrTransient), true, 0},
		"failed with a nil batch":      {context.Background(), nil, fmt.Errorf("page 1: %w", platform.ErrTransient), true, 0},
		"stopped part-way":             {stopped, &platform.IssueAndPRBatch{Issues: []model.Issue{{Number: 1}}}, context.Canceled, true, 0},
	} {
		t.Run(name, func(t *testing.T) {
			sc, _ := partialListingCollector(tc.batch, tc.err)
			result := &CollectResult{}
			pre := sc.preEnumerateIfGraphQL(tc.ctx, "o", "r", time.Time{}, result)
			if len(result.Errors) != 0 {
				t.Errorf("errors recorded: %v", result.Errors)
			}
			if (pre.issues == nil) != tc.wantNil || len(pre.issues) != tc.wantCount {
				t.Errorf("issues = %v (nil %v); want nil %v with %d", pre.issues, pre.issues == nil, tc.wantNil, tc.wantCount)
			}
		})
	}
}

// GitHub's client lists issues, then pull requests. When the PULL REQUEST
// half fails, it returns the issues, complete, and no pull request at all
// (platform.ErrPullRequestsNotListed), and collectPRs lists them through
// REST, in full. Nothing is missing, so the job must not fail: the first
// cut of 0.29.334 failed it, and a repository whose pull request listing
// fails every time would never have advanced (review round 1, A-1).
func TestIssuesCompleteAndPullRequestsNotListedIsNotAFailure(t *testing.T) {
	cause := fmt.Errorf("graphql pullRequests listing: %w: %w", platform.ErrPullRequestsNotListed, platform.ErrTransient)
	for name, issues := range map[string][]model.Issue{"some issues": {{Number: 1}, {Number: 2}}, "no issues": nil} {
		t.Run(name, func(t *testing.T) {
			sc, logs := partialListingCollector(&platform.IssueAndPRBatch{Issues: issues}, cause)
			result := &CollectResult{}
			pre := sc.preEnumerateIfGraphQL(context.Background(), "o", "r", time.Time{}, result)
			if len(result.Errors) != 0 {
				t.Fatalf("a complete collection failed its job: %v", result.Errors)
			}
			if pre.issues == nil || len(pre.issues) != len(issues) {
				t.Errorf("issues = %v (nil %v); want the complete listing, non-nil so no REST issue listing repeats it", pre.issues, pre.issues == nil)
			}
			if pre.prs != nil {
				t.Errorf("prs = %v; want nil, so collectPRs lists them through REST", pre.prs)
			}
			if !strings.Contains(logs.String(), "level=WARN") {
				t.Errorf("the fallback logs no WARN:\n%s", logs.String())
			}
		})
	}
	// The marker does not excuse a listing that DID return pull requests.
	sc, _ := partialListingCollector(&platform.IssueAndPRBatch{PullRequests: []model.PullRequest{{Number: 3}}}, cause)
	result := &CollectResult{}
	sc.preEnumerateIfGraphQL(context.Background(), "o", "r", time.Time{}, result)
	if len(result.Errors) != 1 {
		t.Errorf("a pull request prefix with the marker must still fail the job: %v", result.Errors)
	}
}

// In full GraphQL mode the repo-wide /issues/comments listing is skipped
// because issue comments arrive inline with the unified listing. That was
// decided from CONFIGURATION, so when the listing failed and the issues came
// from REST (which carries no comments), the comments of that window were
// never fetched and the job succeeded (review round 1, A-2; pre-existing).
// The skip is decided from what the listing delivered.
func TestIssueCommentsListingIsSkippedOnlyWhenTheListingDeliveredThem(t *testing.T) {
	transient := fmt.Errorf("page 1: %w", platform.ErrTransient)
	for name, tc := range map[string]struct {
		batch    *platform.IssueAndPRBatch
		err      error
		wantSkip bool
	}{
		"listing complete":                      {&platform.IssueAndPRBatch{Issues: []model.Issue{{Number: 1}}}, nil, true},
		"listing complete and empty":            {&platform.IssueAndPRBatch{}, nil, true},
		"listing failed before anything":        {&platform.IssueAndPRBatch{}, transient, false},
		"issues complete, pull requests failed": {&platform.IssueAndPRBatch{Issues: []model.Issue{{Number: 1}}}, fmt.Errorf("%w: %w", platform.ErrPullRequestsNotListed, platform.ErrTransient), true},
	} {
		t.Run(name, func(t *testing.T) {
			sc, _ := partialListingCollector(tc.batch, tc.err)
			sc.prChildMode = "graphql"
			sc.platID = int16(model.PlatformGitHub)
			result := &CollectResult{}
			sc.preEnumerateIfGraphQL(context.Background(), "o", "r", time.Time{}, result)
			if got := sc.issueCommentsArrivedInline(result); got != tc.wantSkip {
				t.Errorf("skip the /issues/comments listing = %v, want %v", got, tc.wantSkip)
			}
		})
	}
	// Never on a collector that is not in full GraphQL mode.
	sc, _ := partialListingCollector(&platform.IssueAndPRBatch{}, nil)
	sc.prChildMode = "rest"
	sc.platID = int16(model.PlatformGitHub)
	result := &CollectResult{}
	sc.preEnumerateIfGraphQL(context.Background(), "o", "r", time.Time{}, result)
	if sc.issueCommentsArrivedInline(result) {
		t.Error("rest PR child mode skips the comments listing")
	}
}

// commentsCountingClient counts the repo-wide comment listings it is asked
// for and answers each with nothing.
type commentsCountingClient struct {
	platform.Client
	issueComments, reviewComments int
}

func (*commentsCountingClient) Platform() model.Platform { return model.PlatformGitHub }

func (f *commentsCountingClient) ListIssueComments(context.Context, string, string, time.Time) iter.Seq2[platform.MessageWithRef, error] {
	f.issueComments++
	return func(func(platform.MessageWithRef, error) bool) {}
}

func (f *commentsCountingClient) ListReviewComments(context.Context, string, string, time.Time) iter.Seq2[platform.ReviewCommentWithRef, error] {
	f.reviewComments++
	return func(func(platform.ReviewCommentWithRef, error) bool) {}
}

// collectMessages itself, in full GraphQL mode: the repo-wide
// /issues/comments listing runs exactly when the unified listing did not
// deliver the issues, with a WARN that says so, and a shutdown logs nothing
// (review round 2, C-2 and C-3; round 3, D-3: a behaviour test, where a
// source pin stood).
func TestCollectMessagesListsIssueCommentsWhenTheListingDidNot(t *testing.T) {
	stopped, stop := context.WithCancel(context.Background())
	stop()
	for name, tc := range map[string]struct {
		ctx       context.Context
		inline    bool
		wantCalls int
		wantWarn  bool
	}{
		"the listing delivered the issues": {context.Background(), true, 0, false},
		"the listing delivered nothing":    {context.Background(), false, 1, true},
		"shutdown":                         {stopped, false, 1, false},
	} {
		t.Run(name, func(t *testing.T) {
			var logs bytes.Buffer
			client := &commentsCountingClient{}
			sc := &StagedCollector{
				client: client, listingMode: "graphql", prChildMode: "graphql",
				platID: int16(model.PlatformGitHub),
				logger: slog.New(slog.NewTextHandler(&logs, nil)),
			}
			result := &CollectResult{issueCommentsInline: tc.inline}
			sc.collectMessages(tc.ctx, nil, "o", "r", time.Time{}, result)
			if client.issueComments != tc.wantCalls {
				t.Errorf("%d /issues/comments listings, want %d", client.issueComments, tc.wantCalls)
			}
			if client.reviewComments != 1 {
				t.Errorf("%d review comment listings, want 1 (it runs in every mode)", client.reviewComments)
			}
			if got := strings.Contains(logs.String(), "level=WARN"); got != tc.wantWarn {
				t.Errorf("WARN logged = %v, want %v:\n%s", got, tc.wantWarn, logs.String())
			}
		})
	}
}
