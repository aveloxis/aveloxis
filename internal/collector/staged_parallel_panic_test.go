// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// panickingListClient is a REST-mode forge whose issue listing panics, whose
// event listing fails with errEvents and whose other listings are empty.
type panickingListClient struct {
	platform.Client
	errEvents error
}

func (*panickingListClient) Platform() model.Platform { return model.PlatformGitHub }

func (*panickingListClient) ListIssues(context.Context, string, string, time.Time) iter.Seq2[model.Issue, error] {
	return func(func(model.Issue, error) bool) { panic("issue decoder met a shape it does not know") }
}

func (*panickingListClient) ListPullRequests(context.Context, string, string, time.Time) iter.Seq2[model.PullRequest, error] {
	return func(func(model.PullRequest, error) bool) {}
}

func (f *panickingListClient) ListRepoEvents(context.Context, string, string, time.Time) iter.Seq2[platform.RepoEvent, error] {
	return func(yield func(platform.RepoEvent, error) bool) { yield(platform.RepoEvent{}, f.errEvents) }
}

func (*panickingListClient) ListIssueComments(context.Context, string, string, time.Time) iter.Seq2[platform.MessageWithRef, error] {
	return func(func(platform.MessageWithRef, error) bool) {}
}

func (*panickingListClient) ListReviewComments(context.Context, string, string, time.Time) iter.Seq2[platform.ReviewCommentWithRef, error] {
	return func(func(platform.ReviewCommentWithRef, error) bool) {}
}

// A panic in one of the three parallel listing workers was recovered and
// logged, and nothing else: the worker's merge never ran, so the job's
// result held no error from it and the job succeeded with that whole
// listing missing (0.29.334; safego.RecoverWith is the 0.29.71 rule for
// work whose caller must learn it failed). The sibling workers' results and
// errors must survive.
func TestAPanicInAParallelListingWorkerFailsTheJob(t *testing.T) {
	errEvents := fmt.Errorf("events page 2: %w", platform.ErrTransient)
	sc := &StagedCollector{
		client:      &panickingListClient{errEvents: errEvents},
		listingMode: "rest",
		prChildMode: "rest",
		platID:      int16(model.PlatformGitHub),
		logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	result := &CollectResult{}
	sc.collectParallel(context.Background(), 1, "o", "r", time.Time{}, result)

	var sawPanic, sawEvents bool
	for _, err := range result.Errors {
		if errors.Is(err, errEvents) {
			sawEvents = true
		}
		if strings.Contains(err.Error(), "collect-issues") && errors.Is(err, errWorkerPanicked) {
			sawPanic = true
		}
	}
	if !sawPanic {
		t.Errorf("the issue worker's panic is not among the job's errors: %v", result.Errors)
	}
	if !sawEvents {
		t.Errorf("the event worker's own error was lost: %v", result.Errors)
	}
}
