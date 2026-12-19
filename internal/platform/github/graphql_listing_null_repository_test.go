// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// The issue listing's second page comes back with a null repository (the
// forge's per-path error names it). Before 0.29.334 the page decoded as an
// empty connection with no next page, so the listing ENDED there as complete
// with page 1's issues and no error. It must return the error with page 1
// kept, so the staged collector stages the prefix and fails the job.
func TestIssueListingStopsWithAnErrorOnANullRepository(t *testing.T) {
	for name, tc := range map[string]struct {
		page2    string
		wantSkip bool
	}{
		"an internal error on the repository": {
			`{"data":{"repository":null},"errors":[{"type":"INTERNAL","path":["repository"],"message":"Something went wrong."}]}`, false,
		},
		"null with no error entry": {`{"data":{"repository":null}}`, false},
		"the repository is gone":   {`{"data":{"repository":null},"errors":[{"type":"NOT_FOUND","path":["repository"],"message":"Could not resolve to a Repository with the name 'o/r'."}]}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(platform.SetServerErrorSleepForTest(func(ctx context.Context, _ time.Duration) error { return ctx.Err() }))
			var issuePages atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				w.Header().Set("Content-Type", "application/json")
				if !strings.Contains(string(raw), "IssuesList") {
					t.Errorf("a query other than the issue listing ran after it failed: %.80s", raw)
					_, _ = w.Write([]byte(`{"data":{"repository":{}}}`))
					return
				}
				if issuePages.Add(1) == 1 {
					_, _ = w.Write([]byte(`{"data":{"repository":{"issues":{"nodes":[{"databaseId":11,"number":1,"title":"one"}],"pageInfo":{"hasNextPage":true,"endCursor":"c1"}}}}}`))
					return
				}
				_, _ = w.Write([]byte(tc.page2))
			}))
			defer server.Close()

			batch, err := newTestGraphQLClient(t, server.URL).ListIssuesAndPRs(context.Background(), "o", "r", time.Time{})
			if err == nil {
				t.Fatalf("the listing ended as complete on a null repository (%d issues)", len(batch.Issues))
			}
			if batch == nil || len(batch.Issues) != 1 || batch.Issues[0].Number != 1 {
				t.Errorf("page 1 was not kept with the error: %+v", batch)
			}
			if got := platform.ClassifyError(err) == platform.ClassSkip; got != tc.wantSkip {
				t.Errorf("skip class = %v, want %v (%v)", got, tc.wantSkip, err)
			}
		})
	}
}

// The GitHub client marks an error from the PULL REQUEST half, and only
// that one: the issues before it are complete and no pull request is
// returned, which is what lets the collector list pull requests through REST
// without failing the job. An error in the ISSUE half must not carry the
// marker: issues returned beside it are a prefix.
func TestListIssuesAndPRsMarksOnlyAPullRequestHalfFailure(t *testing.T) {
	const global = `{"errors":[{"type":"INTERNAL","message":"Something went wrong."}]}`
	for name, tc := range map[string]struct {
		failIssues bool
		wantMarked bool
	}{
		"the pull request half fails": {false, true},
		"the issue half fails":        {true, false},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				w.Header().Set("Content-Type", "application/json")
				isIssues := strings.Contains(string(raw), "IssuesList")
				switch {
				case isIssues && tc.failIssues, !isIssues:
					_, _ = w.Write([]byte(global))
				default:
					_, _ = w.Write([]byte(`{"data":{"repository":{"issues":{"nodes":[{"databaseId":11,"number":1}],"pageInfo":{"hasNextPage":false}}}}}`))
				}
			}))
			defer server.Close()

			batch, err := newTestGraphQLClient(t, server.URL).ListIssuesAndPRs(context.Background(), "o", "r", time.Time{})
			if err == nil {
				t.Fatal("no error")
			}
			if got := errors.Is(err, platform.ErrPullRequestsNotListed); got != tc.wantMarked {
				t.Errorf("marked = %v, want %v (%v)", got, tc.wantMarked, err)
			}
			if batch == nil || len(batch.PullRequests) != 0 {
				t.Errorf("pull requests were returned beside the error: %+v", batch)
			}
			if tc.wantMarked && len(batch.Issues) != 1 {
				t.Errorf("the complete issue listing was not returned: %+v", batch.Issues)
			}
		})
	}
}

// The pull request batch against a repository GitHub will not answer for:
// ONE request, an error, no split and no REST rescue (review round 2, C-1).
func TestPRBatchFailsOnceOnAnUnansweredRepository(t *testing.T) {
	for name, body := range map[string]string{
		"forbidden for this key":   `{"data":{"repository":null},"errors":[{"type":"FORBIDDEN","path":["repository"],"message":"Resource protected by organization SAML enforcement."}]}`,
		"not found":                `{"data":{"repository":null},"errors":[{"type":"NOT_FOUND","path":["repository"],"message":"Could not resolve to a Repository with the name 'x/y'."}]}`,
		"null with no error entry": `{"data":{"repository":null}}`,
	} {
		t.Run(name, func(t *testing.T) {
			var graphql, rest atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if r.URL.Path != "/graphql" {
					rest.Add(1)
					w.WriteHeader(http.StatusNotFound)
					_, _ = w.Write([]byte(`{"message":"Not Found"}`))
					return
				}
				graphql.Add(1)
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()

			batch, err := newTestGraphQLClient(t, server.URL).fetchPRBatchWithSubdivide(context.Background(), "x", "y", []int{1, 2, 3, 4, 5, 6, 7, 8, 9, 10})
			if !errors.Is(err, platform.ErrGraphQLRootUnanswered) {
				t.Fatalf("error %v with %d staged; want ErrGraphQLRootUnanswered", err, len(batch))
			}
			if g, r := graphql.Load(), rest.Load(); g != 1 || r != 0 {
				t.Errorf("%d GraphQL and %d REST requests; want 1 and 0", g, r)
			}
		})
	}
}

// A null CONNECTION under an answered repository (0.30.3 round 1, A1): the
// issues or pullRequests connection of page 2 comes back null beside the
// per-path error the parser tolerates. Decoded into a value struct it was
// zero nodes and no next page, so the listing ended there as complete: the
// job was green and last_collected moved past the items never listed. It is
// an error now, with page 1 kept; on the pull request half it carries the
// marker that sends pull requests to REST.
func TestListingStopsWithAnErrorOnANullConnection(t *testing.T) {
	const issuePage1 = `{"data":{"repository":{"issues":{"nodes":[{"databaseId":11,"number":1,"title":"one"}],"pageInfo":{"hasNextPage":true,"endCursor":"c1"}}}}}`
	const issuesDone = `{"data":{"repository":{"issues":{"nodes":[],"pageInfo":{"hasNextPage":false}}}}}`
	const prPage1 = `{"data":{"repository":{"pullRequests":{"nodes":[{"databaseId":21,"number":2,"title":"two","updatedAt":"2026-12-01T00:00:00Z"}],"pageInfo":{"hasNextPage":true,"endCursor":"p1"}}}}}`
	for name, tc := range map[string]struct {
		issues, prs []string // the pages each listing is answered with, in order
		wantIssues  int
		wantPRMark  bool
	}{
		"issues null on page 2": {
			issues:     []string{issuePage1, `{"data":{"repository":{"issues":null}},"errors":[{"type":"INTERNAL","path":["repository","issues"],"message":"Something went wrong."}]}`},
			wantIssues: 1,
		},
		"issues null on page 2 with no error": {
			issues:     []string{issuePage1, `{"data":{"repository":{"issues":null}}}`},
			wantIssues: 1,
		},
		"pull requests null on page 2": {
			issues:     []string{issuesDone},
			prs:        []string{prPage1, `{"data":{"repository":{"pullRequests":null}},"errors":[{"type":"INTERNAL","path":["repository","pullRequests"],"message":"Something went wrong."}]}`},
			wantPRMark: true,
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Cleanup(platform.SetServerErrorSleepForTest(func(ctx context.Context, _ time.Duration) error { return ctx.Err() }))
			var issuePages, prPages atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				raw, _ := io.ReadAll(r.Body)
				w.Header().Set("Content-Type", "application/json")
				var pages []string
				var n int32
				switch {
				case strings.Contains(string(raw), "IssuesList"):
					pages, n = tc.issues, issuePages.Add(1)
				case strings.Contains(string(raw), "PRList"):
					pages, n = tc.prs, prPages.Add(1)
				}
				if int(n) < 1 || int(n) > len(pages) {
					t.Errorf("an unexpected query (page %d): %.80s", n, raw)
					_, _ = w.Write([]byte(`{"errors":[{"type":"INTERNAL","message":"unexpected"}]}`))
					return
				}
				_, _ = w.Write([]byte(pages[n-1]))
			}))
			defer server.Close()

			batch, err := newTestGraphQLClient(t, server.URL).ListIssuesAndPRs(context.Background(), "o", "r", time.Time{})
			if err == nil {
				t.Fatalf("the listing ended as complete on a null connection (%d issues, %d pull requests)", len(batch.Issues), len(batch.PullRequests))
			}
			if batch == nil || len(batch.Issues) != tc.wantIssues {
				t.Errorf("issues kept with the error: %+v; want %d", batch, tc.wantIssues)
			}
			if got := errors.Is(err, platform.ErrPullRequestsNotListed); got != tc.wantPRMark {
				t.Errorf("pull-request marker = %v, want %v (%v)", got, tc.wantPRMark, err)
			}
			if platform.ClassifyError(err) == platform.ClassSkip {
				t.Errorf("a null connection classified as a skip: %v", err)
			}
		})
	}
}
