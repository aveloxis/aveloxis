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

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// The approvals answer as gitlab.com gives it (the shape of
// GET /projects/:id/merge_requests/:iid/approvals read on 2026-12-17; the
// values are made up). An entry is a user and a time. It has NO id.
const approvalsJSON = `{"id":5001,"iid":7,"approved":true,"approvals_required":2,"approvals_left":0,
 "approved_by":[
  {"user":{"id":11,"username":"ada","name":"Ada","state":"active","web_url":"https://gitlab.example/ada"},"approved_at":"2026-12-01T10:00:00.000Z"},
  {"user":{"id":22,"username":"bo","name":"Bo","state":"active","web_url":"https://gitlab.example/bo"},"approved_at":"2026-12-02T11:30:00.000Z"}]}`

// GitLab's approvals were returned as REVIEWS with the entry's `id` as the
// review id. The entry has no id, so every review had id 0 and the reviews
// table's unique key kept one per merge request. They are approvals now,
// each with its approver's user id and its time (0.29.337).
func TestApprovalsAreReadWithTheirApproverAndTime(t *testing.T) {
	client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/approvals") {
			_, _ = w.Write([]byte(approvalsJSON))
			return
		}
		_, _ = w.Write([]byte(`[]`))
	}))
	var lister platform.PRApprovalLister = client // GitLab lists approvals
	got, err := lister.ListPRApprovals(context.Background(), "g", "p", 7)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 {
		t.Fatalf("%d approvals, want both approvers", len(got))
	}
	want := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	a := got[0]
	if a.ApproverPlatformUserID != 11 || a.ApproverRef.Login != "ada" || a.ApprovedAt == nil || !a.ApprovedAt.Equal(want) {
		t.Errorf("first approval = user %d, login %q, at %v; want 11, ada, %v", a.ApproverPlatformUserID, a.ApproverRef.Login, a.ApprovedAt, want)
	}
	if a.PlatformID != model.PlatformGitLab || got[1].ApproverPlatformUserID != 22 {
		t.Errorf("platform %v, second approver %d", a.PlatformID, got[1].ApproverPlatformUserID)
	}

	// And they are no longer reviews: GitLab has no review object.
	for rv, err := range client.ListPRReviews(context.Background(), "g", "p", 7) {
		if err != nil {
			t.Fatal(err)
		}
		t.Errorf("an approval is still returned as a review: %+v", rv)
	}
}

// A merge request with no approvals answers an empty list, which is a
// complete answer (every approval withdrawn), and a failed request is an
// error, never an empty list.
func TestApprovalsTellAnEmptyAnswerFromAFailedOne(t *testing.T) {
	status := http.StatusOK
	client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		_, _ = w.Write([]byte(`{"approved_by":[]}`))
	}))
	got, err := client.ListPRApprovals(context.Background(), "g", "p", 7)
	if err != nil || len(got) != 0 {
		t.Fatalf("no approvals = (%v, %v); want an empty list and no error", got, err)
	}
	status = http.StatusNotFound
	if _, err := client.ListPRApprovals(context.Background(), "g", "p", 7); err == nil {
		t.Error("a 404 read as an empty list of approvals: the caller would clear the stored ones")
	}
}

// The batch carries the approvals with their "read" mark: read in full, a
// 404 (not read: the stored set is left alone), and a failure (the batch
// fails, as for its other children).
func TestPRBatchCarriesApprovalsOnlyWhenTheyWereRead(t *testing.T) {
	t.Cleanup(platform.SetServerErrorSleepForTest(func(ctx context.Context, _ time.Duration) error { return ctx.Err() }))
	for name, tc := range map[string]struct {
		status   int
		wantRead bool
		wantN    int
		wantErr  bool
	}{
		"read":        {http.StatusOK, true, 2, false},
		"not found":   {http.StatusNotFound, false, 0, false},
		"server fail": {http.StatusInternalServerError, false, 0, true},
		// A 200 without the list is not an answer: the batch fails, as on
		// any other child that could not be read.
		"no list": {http.StatusAccepted, false, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				path := r.URL.Path
				switch {
				case strings.HasSuffix(path, "/approvals"):
					if tc.status == http.StatusAccepted { // the "no list" case: a 200 with another shape
						_, _ = w.Write([]byte(`{}`))
						return
					}
					if tc.status != http.StatusOK {
						w.WriteHeader(tc.status)
						return
					}
					_, _ = w.Write([]byte(approvalsJSON))
				case strings.HasSuffix(path, "/merge_requests/1"):
					_, _ = w.Write([]byte(mr1JSON))
				case strings.Contains(path, "/merge_requests/1/"):
					_, _ = w.Write([]byte(`[]`))
				default:
					_, _ = w.Write([]byte(`{"id":11,"path_with_namespace":"owner/repo"}`))
				}
			}))
			batch, err := client.FetchPRBatch(context.Background(), "owner", "repo", []int{1})
			if (err != nil) != tc.wantErr {
				t.Fatalf("FetchPRBatch error = %v, want an error: %v", err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if len(batch) != 1 {
				t.Fatalf("%d staged merge requests, want 1", len(batch))
			}
			if got := batch[0]; got.ApprovalsRead != tc.wantRead || len(got.Approvals) != tc.wantN {
				t.Errorf("approvals read = %v with %d; want %v with %d", got.ApprovalsRead, len(got.Approvals), tc.wantRead, tc.wantN)
			}
			if len(batch[0].Reviews) != 0 {
				t.Errorf("approvals are still staged as reviews: %+v", batch[0].Reviews)
			}
		})
	}
}

// The caller replaces the stored approvals with the answer, so only an
// answer that carries the `approved_by` list is one: a 200 of another
// shape (a proxy's page, an error object, a null) is an error, never "no
// approvals".
func TestApprovalsRefuseAnAnswerWithoutTheApprovedByList(t *testing.T) {
	for _, body := range []string{`{}`, `{"message":"x"}`, `{"approved_by":null}`, `null`} {
		client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(body))
		}))
		got, err := client.ListPRApprovals(context.Background(), "g", "p", 1)
		if err == nil {
			t.Errorf("body %s: read as %d approvals with no error; the stored set would be replaced by it", body, len(got))
		}
		// Not skip-class: a skip leaves the set unread without a word, and
		// this is a failure the paths count (REST) or fail on (batch).
		if err != nil && (!errors.Is(err, platform.ErrTransient) || platform.ClassifyError(err) == platform.ClassSkip) {
			t.Errorf("body %s: error %v; want one that wraps ErrTransient and is not skip-class", body, err)
		}
	}
	// An empty list IS an answer: nobody approves.
	client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"approved_by":[]}`))
	}))
	if got, err := client.ListPRApprovals(context.Background(), "g", "p", 1); err != nil || len(got) != 0 {
		t.Errorf("an empty approved_by list: %d approvals, error %v; want none and no error", len(got), err)
	}
}
