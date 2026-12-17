// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// GitLab's unified listing is two REST walks. When the merge request walk
// fails before it read anything, the issues are complete and the caller
// lists merge requests itself (platform.ErrPullRequestsNotListed), as it did
// before 0.29.334; without the marker the staged collector read the issues
// as a prefix and failed the job (review round 2, C-4). When merge requests
// WERE read, the error is unmarked: they are a prefix.
func TestListIssuesAndPRsMarksAMergeRequestWalkThatReadNothing(t *testing.T) {
	t.Cleanup(platform.SetServerErrorSleepForTest(func(ctx context.Context, _ time.Duration) error { return ctx.Err() }))
	for name, tc := range map[string]struct {
		firstPageOK bool
		wantMarked  bool
	}{
		"fails on its first page":  {false, true},
		"fails on its second page": {true, false},
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case strings.Contains(r.URL.Path, "/merge_requests") && tc.firstPageOK && r.URL.Query().Get("page") != "2":
					w.Header().Set("X-Next-Page", "2")
					_, _ = w.Write([]byte(`[{"id":21,"iid":3,"title":"mr"}]`))
				case strings.Contains(r.URL.Path, "/merge_requests"):
					w.WriteHeader(http.StatusInternalServerError)
				case strings.Contains(r.URL.Path, "/issues"):
					_, _ = w.Write([]byte(`[{"id":11,"iid":1,"title":"issue"}]`))
				default:
					_, _ = w.Write([]byte(`[]`))
				}
			}))
			batch, err := client.ListIssuesAndPRs(context.Background(), "g", "p", time.Time{})
			if err == nil {
				t.Fatal("no error")
			}
			if got := errors.Is(err, platform.ErrPullRequestsNotListed); got != tc.wantMarked {
				t.Errorf("marked = %v, want %v (%v; %d merge requests)", got, tc.wantMarked, err, len(batch.PullRequests))
			}
			if len(batch.Issues) != 1 {
				t.Errorf("issues = %d, want the complete listing", len(batch.Issues))
			}
			if tc.wantMarked != (len(batch.PullRequests) == 0) {
				t.Errorf("%d merge requests beside marked=%v", len(batch.PullRequests), tc.wantMarked)
			}
		})
	}
}
