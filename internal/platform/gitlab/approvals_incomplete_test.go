// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// The caller REPLACES the stored approvals with the answer. An answer that
// names an approver with no user id (a null entry, a null user, an id of 0
// or below) is not the set: replacing the stored set with the members that
// could be read would remove the unreadable member's stored row, and the
// store cannot write that member either (SR-6). The client returns no
// approvals and ErrIncompleteChildSet, and warns once, with the project,
// the merge request and the two counts (0.30.3).
func TestApprovalsWithAnUnidentifiableApproverAreNotTheSet(t *testing.T) {
	for name, tc := range map[string]struct {
		body                     string
		unidentified, identified int
	}{
		"a null entry":                    {`{"approved_by":[null]}`, 1, 0},
		"a null user beside a known one":  {`{"approved_by":[{"user":{"id":11}},{"user":null}]}`, 1, 1},
		"a user of id 0":                  {`{"approved_by":[{"user":{"id":0}}]}`, 1, 0},
		"a negative id":                   {`{"approved_by":[{"user":{"id":22}},{"user":{"id":-3}},{"user":{"id":11}}]}`, 1, 2},
		"an entry with no user key":       {`{"approved_by":[{"approved_at":"2026-12-01T10:00:00Z"}]}`, 1, 0},
		"two unidentifiable, one known":   {`{"approved_by":[null,{"user":{"id":11}},{"user":null}]}`, 2, 1},
		"the unknown one first in a list": {`{"approved_by":[{"user":null},{"user":{"id":11}}]}`, 1, 1},
	} {
		t.Run(name, func(t *testing.T) {
			client, capture := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			got, err := client.ListPRApprovals(context.Background(), "grp", "proj", 7)
			if !errors.Is(err, platform.ErrIncompleteChildSet) {
				t.Fatalf("error = %v; want ErrIncompleteChildSet: the caller would replace the stored set with %d approvals", err, len(got))
			}
			if got != nil {
				t.Errorf("%d approvals returned beside the error; want none", len(got))
			}
			// Not a transient failure: GitLab answering this way on every
			// cycle must not fail the merge request's batch on every cycle.
			if errors.Is(err, platform.ErrTransient) {
				t.Errorf("error %v wraps ErrTransient", err)
			}
			warns := approvalWarnings(capture)
			if len(warns) != 1 {
				t.Fatalf("%d WARN lines; want exactly one", len(warns))
			}
			w := warns[0]
			if w.attrs["project"] != "grp/proj" || w.attrs["merge_request"] != int64(7) ||
				w.attrs["unidentified"] != int64(tc.unidentified) || w.attrs["identified"] != int64(tc.identified) {
				t.Errorf("WARN attrs = %v; want project grp/proj, merge_request 7, unidentified %d, identified %d",
					w.attrs, tc.unidentified, tc.identified)
			}
		})
	}

	// The two answers that are unchanged: an empty list is the set (nobody
	// approves), and an answer without the list is the existing error.
	client, capture := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"approved_by":[]}`))
	}))
	got, err := client.ListPRApprovals(context.Background(), "grp", "proj", 7)
	if err != nil || got == nil || len(got) != 0 {
		t.Errorf("an empty list = (%v, %v); want an empty, non-nil list and no error", got, err)
	}
	if n := len(approvalWarnings(capture)); n != 0 {
		t.Errorf("an empty list logged %d WARN lines", n)
	}
	client, _ = newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	if _, err := client.ListPRApprovals(context.Background(), "grp", "proj", 7); !errors.Is(err, platform.ErrTransient) || errors.Is(err, platform.ErrIncompleteChildSet) {
		t.Errorf("an answer without the list: error %v; want the ErrTransient it was, not ErrIncompleteChildSet", err)
	}
}

// In the batch, an approvals answer that is not the set leaves the stored
// approvals alone (ApprovalsRead false) and the merge request is staged with
// its other children: the batch does not fail.
func TestPRBatchStagesAMergeRequestWhoseApprovalsAreNotTheSet(t *testing.T) {
	client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		path := r.URL.Path
		switch {
		case strings.HasSuffix(path, "/approvals"):
			_, _ = w.Write([]byte(`{"approved_by":[{"user":{"id":11}},{"user":null}]}`))
		case strings.HasSuffix(path, "/merge_requests/1"):
			_, _ = w.Write([]byte(mr1JSON))
		case strings.HasSuffix(path, "/merge_requests/1/commits"):
			_, _ = w.Write([]byte(`[{"id":"abc123","message":"m","author_name":"a","author_email":"a@example.com","authored_date":"2026-12-01T10:00:00Z"}]`))
		case strings.Contains(path, "/merge_requests/1/"):
			_, _ = w.Write([]byte(`[]`))
		default:
			_, _ = w.Write([]byte(`{"id":11,"path_with_namespace":"owner/repo"}`))
		}
	}))
	batch, err := client.FetchPRBatch(context.Background(), "owner", "repo", []int{1})
	if err != nil {
		t.Fatalf("FetchPRBatch error = %v; an approvals answer that is not the set must not fail the batch", err)
	}
	if len(batch) != 1 || batch[0].PR.Number != 1 {
		t.Fatalf("%d staged merge requests; want merge request 1", len(batch))
	}
	if got := batch[0]; got.ApprovalsRead || len(got.Approvals) != 0 {
		t.Errorf("approvals read = %v with %d; want not read and none (the stored set stays)", got.ApprovalsRead, len(got.Approvals))
	}
	if len(batch[0].Commits) != 1 {
		t.Errorf("%d commits staged; want 1: the merge request's other children are still read", len(batch[0].Commits))
	}
}

// approvalWarnings returns the WARN lines about approvals the capture holds.
func approvalWarnings(h *captureHandler) []capturedLog {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []capturedLog
	for _, e := range h.logs {
		if e.level == slog.LevelWarn && strings.Contains(strings.ToLower(e.message), "approv") {
			out = append(out, e)
		}
	}
	return out
}
