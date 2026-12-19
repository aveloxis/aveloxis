// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

// 0.29.337: the live canary of the events feed and the approvals answer.
// The decoder of the events feed read fields the feed does not have, and
// its tests passed for as long as it existed, because every one of them
// answered a made-up body: no GitLab event was ever stored. This asks the
// real gitlab.com for the facts the readers depend on, and fails when one
// has changed, so the next drift is a red test and not an empty table.
//
// No token: the events and approvals of a public project are readable
// without one, and the canary must not depend on a secret to give its
// warning. It decodes with the client's own types.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

const liveCanaryProject = "https://gitlab.com/api/v4/projects/gitlab-org%2Fgitlab-runner"

// liveGet answers the body and headers of one unauthenticated GET.
func liveGet(t *testing.T, url string) ([]byte, http.Header) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("User-Agent", "aveloxis-canary")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		t.Fatalf("reading %s: %v", url, err)
	}
	if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
		// A failure, not a skip: a canary that goes quiet when the site
		// is unwell is a canary nobody notices is not running. The
		// message says nothing was learnt about the answers' shape.
		t.Fatalf("gitlab.com answered %d to %s: the canary could not ask (a rate limit or an outage, NOT a change of shape); run it again later", resp.StatusCode, url)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET %s: status %d: %.200s", url, resp.StatusCode, body)
	}
	return body, resp.Header
}

func TestLiveGitLabEventsAndApprovalsShape(t *testing.T) {
	if os.Getenv("AVELOXIS_TEST_NETWORK") != "1" {
		t.Skip("network canary: set AVELOXIS_TEST_NETWORK=1 to run")
	}

	// The feed's fields: every entry has an id, an action name and a time;
	// entries of an issue or a merge request have the parent's number and
	// an author. (The old decoder read `action`, `state` and `user`.)
	body, _ := liveGet(t, liveCanaryProject+"/events?sort=desc&per_page=100")
	var feed []glProjectEvent
	if err := json.Unmarshal(body, &feed); err != nil {
		t.Fatalf("the events feed no longer decodes as a list of entries: %v", err)
	}
	if len(feed) == 0 {
		t.Fatal("the events feed of a very active project answered nothing")
	}
	for _, e := range feed {
		if e.ID == 0 || e.ActionName == "" || e.CreatedAt.IsZero() || e.TargetType == "" && e.TargetIID != 0 {
			t.Fatalf("an entry lacks a field the reader stores: %+v", e)
		}
		if projectEventKind(e.TargetType) != projectEventOfNeither && (e.TargetIID == 0 || e.Author.ID == 0) {
			t.Fatalf("an issue's or merge request's entry has no parent number or no author: %+v", e)
		}
	}

	// What the feed calls a merge and a merge request, asked for by the
	// feed's own filters: the reader stores "accepted" as "merged" and
	// takes "MergeRequest" for a merge request's event.
	body, _ = liveGet(t, liveCanaryProject+"/events?target_type=merge_request&action=merged&per_page=20")
	var merges []glProjectEvent
	if err := json.Unmarshal(body, &merges); err != nil {
		t.Fatal(err)
	}
	if len(merges) == 0 {
		t.Fatal("no merge event in a project that merges daily")
	}
	for _, e := range merges {
		if e.ActionName != "accepted" {
			t.Errorf("a merge is named %q by the feed; the reader maps \"accepted\" to \"merged\" and would store this one under its own name", e.ActionName)
		}
		if projectEventKind(e.TargetType) != projectEventOfMergeRequest || e.TargetIID == 0 || e.Author.ID == 0 {
			t.Errorf("a merge event's target is %q #%d by user %d; the reader needs MergeRequest, a number and an author", e.TargetType, e.TargetIID, e.Author.ID)
		}
		if projectEventAction(e.ActionName) != "merged" {
			t.Errorf("the reader stores this merge as %q", projectEventAction(e.ActionName))
		}
	}

	// An issue's events arrive on "Issue" or "WorkItem" targets, and the
	// feed's issue filter is not what the reader uses. Every entry of the
	// unfiltered page read above, whatever its action, must have a target
	// type this list has: one it has not is a type the reader was never
	// checked against.
	known := map[string]bool{"Issue": true, "WorkItem": true, "MergeRequest": true, "Note": true, "DiffNote": true, "DiscussionNote": true,
		"Project": true, "WikiPage::Meta": true, "Milestone": true, "DesignManagement::Design": true, "": true}
	for _, e := range feed {
		// Deliberately a failure and not a note: the reader ignores a
		// type it does not know, and that is how an issue closed through
		// the work-item path was lost (its target type was new). Someone
		// has to look at a new type once and either teach the reader or
		// add it here.
		if !known[e.TargetType] {
			t.Errorf("the feed has a target type the reader has never been checked against: %q (action %q). If it is an issue's or a merge request's event, projectEventKind must name it; if it is neither, add it to the known list here", e.TargetType, e.ActionName)
		}
	}

	// The offset limit: the page that starts at item 10,000 names no next
	// page, and the one before it does. The reader warns by this number.
	_, before := liveGet(t, liveCanaryProject+"/events?sort=desc&per_page=100&page=100")
	_, at := liveGet(t, liveCanaryProject+"/events?sort=desc&per_page=100&page=101")
	if before.Get("X-Next-Page") != "101" {
		t.Errorf("page 100 names next page %q, was 101: the feed's offset limit moved below %d and a walk that stops there says nothing", before.Get("X-Next-Page"), projectEventsOffsetLimit)
	}
	if at.Get("X-Next-Page") != "" || strings.Contains(at.Get("Link"), `rel="next"`) {
		t.Errorf("page 101 names a next page (%q): the feed's offset limit is no longer %d, and the reader warns of a limit that is not there", at.Get("X-Next-Page"), projectEventsOffsetLimit)
	}

	// The approvals answer: an object with an `approved_by` list (the
	// reader refuses an answer without one), whose entries are a user and
	// a time and carry no id of their own.
	body, _ = liveGet(t, liveCanaryProject+"/merge_requests?state=merged&per_page=5&order_by=updated_at")
	var mrs []struct {
		IID int `json:"iid"`
	}
	if err := json.Unmarshal(body, &mrs); err != nil || len(mrs) == 0 {
		t.Fatalf("no merged merge request to read approvals of (%v)", err)
	}
	sawApprover := false
	for _, mr := range mrs {
		body, _ = liveGet(t, fmt.Sprintf("%s/merge_requests/%d/approvals", liveCanaryProject, mr.IID))
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(body, &raw); err != nil {
			t.Fatalf("the approvals answer of !%d is not an object: %v", mr.IID, err)
		}
		list, ok := raw["approved_by"]
		if !ok || string(list) == "null" {
			t.Fatalf("the approvals answer of !%d has no approved_by list: the reader refuses every answer", mr.IID)
		}
		var approvals []glMRApproval
		if err := json.Unmarshal(list, &approvals); err != nil {
			t.Fatalf("approved_by of !%d no longer decodes: %v", mr.IID, err)
		}
		for _, a := range approvals {
			sawApprover = true
			if a.User.ID == 0 {
				t.Errorf("an approver of !%d has no numeric user id: the approval cannot be stored", mr.IID)
			}
			// The time: every reader counts an approval by it, so an
			// approval decoded with none is stored and counted nowhere.
			if a.ApprovedAt == nil || a.ApprovedAt.IsZero() {
				t.Errorf("an approval of !%d decodes with no approved_at: the readers count approvals by that time, and would count none", mr.IID)
			}
		}
	}
	if !sawApprover {
		t.Log("none of the five merge requests read had an approver; the entry shape was not checked on this run")
	}
}
