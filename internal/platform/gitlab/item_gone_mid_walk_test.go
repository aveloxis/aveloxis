// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// An item deleted between its own pages (0.30.3 round 2, 2B-2): a later
// page of ONE item's notes answers 404. Since the later-page rule that page
// truncates its listing, and the repository-wide comment walk failed the
// job with every later item's notes unread. The item is gone, so it is
// skipped as a first-page 404 always was, and the walk goes on.
func TestAnItemGoneBetweenItsNotesPagesIsSkipped(t *testing.T) {
	for name, status := range map[string]int{"404": http.StatusNotFound, "410": http.StatusGone} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path := r.URL.Path
				w.Header().Set("Content-Type", "application/json")
				switch {
				case strings.HasSuffix(path, "/issues/7/notes"):
					if r.URL.Query().Get("page") == "2" {
						w.WriteHeader(status)
						_, _ = io.WriteString(w, `{"message":"404 Not found"}`)
						return
					}
					w.Header().Set("X-Next-Page", "2")
					_, _ = io.WriteString(w, `[{"id":501,"body":"a","system":false,"created_at":"2026-08-01T00:00:00Z","author":{"id":9,"username":"u"}}]`)
					return
				case strings.HasSuffix(path, "/issues/8/notes"):
					_, _ = io.WriteString(w, `[{"id":601,"body":"b","system":false,"created_at":"2026-08-01T00:00:00Z","author":{"id":9,"username":"u"}}]`)
					return
				}
				_, _ = io.WriteString(w, `[{"id":71,"iid":7,"title":"i7","state":"opened","user_notes_count":2,"updated_at":"2026-08-01T00:00:00Z","created_at":"2026-08-01T00:00:00Z"},{"id":81,"iid":8,"title":"i8","state":"opened","user_notes_count":1,"updated_at":"2026-08-01T00:00:00Z","created_at":"2026-08-01T00:00:00Z"}]`)
			}))
			t.Cleanup(srv.Close)
			quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
			c := &Client{http: platform.NewHTTPClient(srv.URL, platform.NewKeyPool([]string{"t"}, quiet), quiet, platform.AuthGitLab), logger: quiet}
			var ids []int64
			for m, err := range c.ListIssueComments(t.Context(), "o", "r", time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)) {
				if err != nil {
					t.Fatalf("the walk failed on an item gone between its pages: %v (class %v)", err, platform.ClassifyError(err))
				}
				ids = append(ids, m.Message.PlatformMsgID)
			}
			if len(ids) != 2 || ids[1] != 601 {
				t.Errorf("notes %v; want 501 and the LATER item's 601", ids)
			}
		})
	}
}

// The same for the two merge request walks: its notes and its discussions.
func TestAMergeRequestGoneBetweenItsNotesOrDiscussionPagesIsSkipped(t *testing.T) {
	const note = `{"id":%d,"body":"b","system":false,"created_at":"2026-08-01T00:00:00Z","author":{"id":9,"username":"u"}%s}`
	const diff = `,"position":{"new_path":"a.go","old_path":"a.go","new_line":3}`
	for name, tc := range map[string]struct {
		child string // the per-merge-request path suffix
		page1 string // merge request 7's first page
		other string // merge request 8's only page
		walk  func(c *Client) (int, error)
	}{
		"notes": {"/notes",
			`[` + fmt.Sprintf(note, 501, "") + `]`,
			`[` + fmt.Sprintf(note, 601, "") + `]`,
			func(c *Client) (int, error) {
				n := 0
				for _, err := range c.ListPRComments(context.Background(), "o", "r", time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)) {
					if err != nil {
						return n, err
					}
					n++
				}
				return n, nil
			}},
		"discussions": {"/discussions",
			`[{"id":"d1","notes":[` + fmt.Sprintf(note, 501, diff) + `]}]`,
			`[{"id":"d2","notes":[` + fmt.Sprintf(note, 601, diff) + `]}]`,
			func(c *Client) (int, error) {
				n := 0
				for _, err := range c.ListReviewComments(context.Background(), "o", "r", time.Date(2026, 7, 1, 0, 0, 0, 0, time.UTC)) {
					if err != nil {
						return n, err
					}
					n++
				}
				return n, nil
			}},
	} {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				path := r.URL.Path
				w.Header().Set("Content-Type", "application/json")
				switch {
				case strings.HasSuffix(path, "/merge_requests/7"+tc.child):
					if r.URL.Query().Get("page") == "2" {
						w.WriteHeader(http.StatusNotFound)
						_, _ = io.WriteString(w, `{"message":"404 Not found"}`)
						return
					}
					w.Header().Set("X-Next-Page", "2")
					_, _ = io.WriteString(w, tc.page1)
					return
				case strings.HasSuffix(path, "/merge_requests/8"+tc.child):
					_, _ = io.WriteString(w, tc.other)
					return
				}
				_, _ = io.WriteString(w, `[{"id":71,"iid":7,"title":"m7","state":"opened","user_notes_count":2,"updated_at":"2026-08-01T00:00:00Z","created_at":"2026-08-01T00:00:00Z"},{"id":81,"iid":8,"title":"m8","state":"opened","user_notes_count":1,"updated_at":"2026-08-01T00:00:00Z","created_at":"2026-08-01T00:00:00Z"}]`)
			}))
			t.Cleanup(srv.Close)
			quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
			c := &Client{http: platform.NewHTTPClient(srv.URL, platform.NewKeyPool([]string{"t"}, quiet), quiet, platform.AuthGitLab), logger: quiet}
			n, err := tc.walk(c)
			if err != nil {
				t.Fatalf("the walk failed on a merge request gone between its pages: %v", err)
			}
			if n != 2 {
				t.Errorf("%d items; want merge request 7's first and merge request 8's", n)
			}
		})
	}
}

// The same for a merge request's commits and files: one gone between those
// pages is staged with what was read, and the batch does not fail (with the
// rule and no exception, the whole batch was dropped).
func TestAMergeRequestGoneBetweenItsCommitPagesKeepsTheBatch(t *testing.T) {
	for name, tc := range map[string]struct {
		suffix string
		page1  string
		count  func(b []platform.StagedPR) int
	}{
		"commits": {"/merge_requests/1/commits",
			`[{"id":"abc123","message":"m","author_name":"a","author_email":"a@example.com","authored_date":"2026-12-01T10:00:00Z"}]`,
			func(b []platform.StagedPR) int { return len(b[0].Commits) }},
		"files": {"/merge_requests/1/diffs",
			`[{"old_path":"a.go","new_path":"a.go","diff":"@@ -1 +1 @@\n-a\n+b\n"}]`,
			func(b []platform.StagedPR) int { return len(b[0].Files) }},
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				path := r.URL.Path
				switch {
				case strings.HasSuffix(path, "/approvals"):
					_, _ = w.Write([]byte(`{"approved_by":[]}`))
				case strings.HasSuffix(path, "/merge_requests/1"):
					_, _ = w.Write([]byte(mr1JSON))
				case strings.HasSuffix(path, tc.suffix):
					if r.URL.Query().Get("page") == "2" {
						w.WriteHeader(http.StatusNotFound)
						_, _ = w.Write([]byte(`{"message":"404 Not found"}`))
						return
					}
					w.Header().Set("X-Next-Page", "2")
					_, _ = w.Write([]byte(tc.page1))
				case strings.Contains(path, "/merge_requests/1/"):
					_, _ = w.Write([]byte(`[]`))
				default:
					_, _ = w.Write([]byte(`{"id":11,"path_with_namespace":"owner/repo"}`))
				}
			}))
			batch, err := client.FetchPRBatch(context.Background(), "owner", "repo", []int{1})
			if err != nil {
				t.Fatalf("FetchPRBatch error = %v; a merge request gone between its pages must not fail the batch", err)
			}
			if len(batch) != 1 || tc.count(batch) != 1 {
				t.Fatalf("batch %d; want merge request 1 with the one %s read", len(batch), name)
			}
		})
	}
}

// What the exception is not: a later page that is NOT gone (a 409) still
// truncates, and so does a later page of the repository-wide listing that
// drives the walk.
func TestItemGoneMidListingIsOnlyAGoneTruncation(t *testing.T) {
	gone := []error{
		platform.ErrNotFound,
		platform.ErrGone,
	}
	for _, e := range gone {
		if !platform.ItemGoneMidListing(wrapTruncated(e)) {
			t.Errorf("%v after page 1 is not read as an item gone", e)
		}
		if platform.ItemGoneMidListing(e) {
			t.Errorf("%v on a first page read as gone MID-listing (it is the plain skip)", e)
		}
	}
	for _, e := range []error{platform.ErrConflict, platform.ErrForbidden, platform.ErrTransient} {
		if platform.ItemGoneMidListing(wrapTruncated(e)) {
			t.Errorf("%v after page 1 read as an item gone", e)
		}
	}
}

func wrapTruncated(e error) error {
	return fmt.Errorf("%w after page 1: %w", platform.ErrListingTruncated, e)
}
