// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// One project event as gitlab.com answers it (the shape of
// GET /projects/:id/events read on 2026-12-17; the values are made up).
// There is no `action`, `state` or `user` in it.
func projectEventJSON(id int64, targetType string, iid int, action, at string) string {
	return `{"id":` + strconv.FormatInt(id, 10) + `,"project_id":9,"action_name":"` + action + `","target_id":5001,"target_iid":` + strconv.Itoa(iid) +
		`,"target_type":"` + targetType + `","author_id":77,"target_title":"a title","created_at":"` + at + `",` +
		`"author":{"id":77,"username":"rev","name":"Rev Iewer","state":"active","locked":false,"avatar_url":"https://gitlab.example/a.png","web_url":"https://gitlab.example/rev"},` +
		`"imported":false,"imported_from":"none","author_username":"rev"}`
}

// feedHandler answers the project's activity feed with events, whatever
// the request asks, and records each request's query.
func feedHandler(mu *sync.Mutex, asked *[]map[string]string, events ...string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := map[string]string{}
		for k, v := range r.URL.Query() {
			q[k] = v[0]
		}
		mu.Lock()
		*asked = append(*asked, q)
		mu.Unlock()
		body := "["
		for i, e := range events {
			if i > 0 {
				body += ","
			}
			body += e
		}
		_, _ = w.Write([]byte(body + "]"))
	})
}

func repoEvents(t *testing.T, client *Client, since time.Time) (issues []model.IssueEvent, prs []model.PullRequestEvent) {
	t.Helper()
	for ev, err := range client.ListRepoEvents(context.Background(), "g", "p", since) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.Issue != nil {
			issues = append(issues, *ev.Issue)
		}
		if ev.PR != nil {
			prs = append(prs, *ev.PR)
		}
	}
	return issues, prs
}

// GitLab's project events were decoded with a struct that reads `action`,
// `state` and `user`. The feed has `action_name`, `author` and
// `target_iid`, so every event arrived with no action, no actor and no
// parent number, and the processor skipped it: no GitLab issue or merge
// request event was ever stored (0.29.337; measured as 0 rows on two
// production databases).
func TestProjectEventsAreDecodedFromTheFeedsOwnFields(t *testing.T) {
	var mu sync.Mutex
	var asked []map[string]string
	client, _ := newTestClientWithCapture(t, feedHandler(&mu, &asked,
		projectEventJSON(101, "MergeRequest", 8238, "approved", "2026-12-17T02:54:20.835Z"),
		projectEventJSON(102, "Issue", 40765, "closed", "2026-12-16T14:31:23.012Z")))

	issues, prs := repoEvents(t, client, time.Time{})
	if len(prs) != 1 {
		t.Fatalf("%d merge request events, want 1", len(prs))
	}
	pr := prs[0]
	if pr.PlatformEventID != 101 || pr.Action != "approved" || pr.PlatformPRID != 8238 {
		t.Errorf("event = id %d, action %q, parent %d; want 101, approved, 8238", pr.PlatformEventID, pr.Action, pr.PlatformPRID)
	}
	if pr.ActorRef.Login != "rev" || pr.ActorRef.PlatformID != 77 {
		t.Errorf("actor = %+v; want login rev, id 77", pr.ActorRef)
	}
	if pr.PlatformID != model.PlatformGitLab || pr.CreatedAt.IsZero() {
		t.Errorf("platform %v, created %v", pr.PlatformID, pr.CreatedAt)
	}
	if len(issues) != 1 || issues[0].Action != "closed" || issues[0].PlatformIssueID != 40765 || issues[0].ActorRef.Login != "rev" {
		t.Fatalf("issue events = %+v; want one, closed, parent 40765, actor rev", issues)
	}
	if pr.Origin.DataSource == "" || issues[0].Origin.DataSource == "" {
		t.Errorf("an event names no data source: merge request %q, issue %q", pr.Origin.DataSource, issues[0].Origin.DataSource)
	}
}

// What the feed calls things, read on gitlab.com (2026-12-17, a public
// project, each action asked for by the feed's own `action` filter):
//   - a merge is named "accepted", never "merged". Every reader counts
//     merges by the action 'merged' (GitHub's name), so it is stored as
//     that.
//   - an issue closed through GitLab's work-item path is an event on a
//     "WorkItem", with the issue's number; `target_type=issue` answers only
//     "Issue" targets and no filter value names work items (400). Of the
//     six issue closes in that project's last 1,000 events, two were on a
//     WorkItem. So the feed is read unfiltered, once, and the target type
//     is judged here.
//   - comments ("Note", "DiffNote", "DiscussionNote"), pushes ("Project")
//     and wiki edits are in the feed and are not issue or merge request
//     events: comments are collected as messages.
func TestProjectEventsUseTheNamesReadersCountAndKeepWorkItems(t *testing.T) {
	var mu sync.Mutex
	var asked []map[string]string
	client, _ := newTestClientWithCapture(t, feedHandler(&mu, &asked,
		projectEventJSON(9, "MergeRequest", 12, "accepted", "2026-12-17T09:00:00.000Z"),
		projectEventJSON(8, "Note", 3, "commented on", "2026-12-17T08:00:00.000Z"),
		projectEventJSON(7, "WorkItem", 28700, "closed", "2026-12-17T07:00:00.000Z"),
		projectEventJSON(6, "Project", 0, "pushed to", "2026-12-17T06:00:00.000Z"),
		projectEventJSON(5, "Issue", 28701, "closed", "2026-12-17T05:00:00.000Z"),
		projectEventJSON(4, "DiffNote", 12, "commented on", "2026-12-17T04:00:00.000Z"),
		projectEventJSON(3, "MergeRequest", 12, "closed", "2026-12-17T03:00:00.000Z")))

	issues, prs := repoEvents(t, client, time.Time{})
	if len(prs) != 2 || prs[0].PlatformEventID != 9 || prs[0].Action != "merged" || prs[1].Action != "closed" {
		t.Errorf("merge request events = %+v; want event 9 as \"merged\" (the feed's \"accepted\") and event 3 as closed", prs)
	}
	if len(issues) != 2 || issues[0].PlatformIssueID != 28700 || issues[1].PlatformIssueID != 28701 || issues[0].Action != "closed" {
		t.Errorf("issue events = %+v; want the WorkItem close of 28700 and the Issue close of 28701", issues)
	}
	mu.Lock()
	if len(asked) != 1 {
		t.Errorf("%d requests for one listing; want 1: the feed is read once for both kinds", len(asked))
	}
	for _, q := range asked {
		if v, ok := q["target_type"]; ok {
			t.Errorf("the feed was asked with target_type=%s: that filter leaves out work items", v)
		}
	}
	mu.Unlock()
}

// GitLab's `after=YYYY-MM-DD` EXCLUDES that day (read on gitlab.com:
// after=<today> answers nothing while today has events). The collector sent
// the day of the last collection, so everything later that same day was
// never listed. The day is judged in the SERVER's time zone, which this
// client does not know (gitlab.com is UTC; another server may be up to 14
// hours either side), so it asks two days back and keeps what is at or
// after since itself. The feed is ordered by event id, not by time, so an
// older event does not end the walk: the date filter does.
func TestProjectEventsDoNotSkipTheRestOfTheLastCollectionsDay(t *testing.T) {
	since := time.Date(2026, 12, 17, 2, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	var asked []map[string]string
	client, _ := newTestClientWithCapture(t, feedHandler(&mu, &asked,
		projectEventJSON(5, "MergeRequest", 1, "opened", "2026-12-17T03:00:00.000Z"),
		projectEventJSON(4, "MergeRequest", 1, "closed", "2026-12-17T01:00:00.000Z"), // older than since, ahead of newer ones
		projectEventJSON(3, "MergeRequest", 1, "approved", "2026-12-17T02:00:00.000Z"),
		projectEventJSON(2, "MergeRequest", 1, "opened", "2026-12-16T23:00:00.000Z"),
		projectEventJSON(1, "MergeRequest", 1, "opened", "2026-12-17T04:00:00.000Z")))
	_, prs := repoEvents(t, client, since)
	var got []int64
	for _, ev := range prs {
		got = append(got, ev.PlatformEventID)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(asked) == 0 || asked[0]["after"] != "2026-12-15" {
		t.Errorf("asked %v; want after=2026-12-15, two days before since's UTC day (the filter excludes the day it names, in the server's zone)", asked)
	}
	if len(got) != 3 || got[0] != 5 || got[1] != 3 || got[2] != 1 {
		t.Errorf("events %v; want [5 3 1]: everything at or after since, wherever it sits in the feed", got)
	}
}

// feedServer answers the events feed as gitlab.com does (read there on
// 2026-12-17): newest first; `after` names a day and EXCLUDES it; the page
// that starts at or past item 10,000
// names no next page (page 100 of 100 names 101; 101 names none), although
// later pages hold entries; and pages come back short. cap is that offset.
type feedServer struct {
	mu       sync.Mutex
	events   []feedEvent // newest first
	cap      int
	requests int
	short    int // entries left out of every page, as gitlab.com's short pages
	// unexpected holds the requests that asked with a parameter the walk
	// must not send: `before` (the feed is not read in date windows) or
	// `target_type` (that filter leaves out work items).
	unexpected []string
}

type feedEvent struct {
	id int64
	at time.Time
}

func (f *feedServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	page, _ := strconv.Atoi(q.Get("page"))
	if page < 1 {
		page = 1
	}
	per, _ := strconv.Atoi(q.Get("per_page"))
	if per < 1 {
		per = 20
	}
	day := func(key string) (time.Time, bool) {
		d, err := time.Parse("2006-01-02", q.Get(key))
		return d, err == nil
	}
	after, hasAfter := day("after")
	f.mu.Lock()
	f.requests++
	if q.Has("before") || q.Has("target_type") {
		f.unexpected = append(f.unexpected, r.URL.RawQuery)
	}
	var match []feedEvent
	for _, e := range f.events {
		d := e.at.UTC().Truncate(24 * time.Hour)
		if hasAfter && !d.After(after) {
			continue
		}
		match = append(match, e)
	}
	f.mu.Unlock()
	lo, hi := (page-1)*per, page*per
	if lo > len(match) {
		lo = len(match)
	}
	if hi > len(match) {
		hi = len(match)
	}
	if hi < len(match) && (page-1)*per < f.cap {
		w.Header().Set("X-Next-Page", strconv.Itoa(page+1))
	}
	served := match[lo:hi]
	if f.short > 0 && len(served) >= f.short {
		// gitlab.com filters a page after cutting it, so pages come back
		// short (71 and 94 of 100 were read there): the entries are gone
		// from the answer, not moved to the next page.
		served = served[:len(served)-f.short]
	}
	body := "["
	for i, e := range served {
		if i > 0 {
			body += ","
		}
		body += projectEventJSON(e.id, "MergeRequest", 1, "opened", e.at.UTC().Format("2006-01-02T15:04:05.000Z"))
	}
	_, _ = w.Write([]byte(body + "]"))
}

// eventsOn makes n events spread over one UTC day, ids descending from top.
func eventsOn(day time.Time, n int, top int64) []feedEvent {
	out := make([]feedEvent, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, feedEvent{id: top - int64(i), at: day.Add(23*time.Hour - time.Duration(i)*time.Second)})
	}
	return out
}

// gitlab.com offers no next page on the events feed past item 10,000
// (read there on 2026-12-17: page 100 of 100 names page 101, page 101 names
// none, and pages 150 and 200 still answer entries). A walk that follows
// the next-page link therefore ends there exactly as a complete one does:
// on one public project the unfiltered feed reached back one month.
//
// The walk stops there and says so: the feed's limit is on an offset, its
// only window is a day, and its order is by id, so any way past the limit
// has to assume how those relate. One warning names the repository and the
// oldest entry reached.
// The pages are short, as gitlab.com's are, so the entries served are fewer
// than the limit: the walk knows by the page offset, not by counting.
func TestProjectEventsStopAtTheFeedsOffsetLimitAndSaySo(t *testing.T) {
	d := func(n int) time.Time { return time.Date(2026, 12, n, 0, 0, 0, 0, time.UTC) }
	feed := &feedServer{cap: 10000, short: 7}
	id := int64(1000000)
	for _, day := range []int{16, 15, 14, 13, 12} { // 6,000 a day for five days: 30,000 entries
		feed.events = append(feed.events, eventsOn(d(day), 6000, id)...)
		id -= 6000
	}
	client, capture := newTestClientWithCapture(t, feed)
	n := 0
	var oldest time.Time
	for ev, err := range client.ListRepoEvents(context.Background(), "g", "p", time.Time{}) {
		if err != nil {
			t.Fatal(err)
		}
		if ev.PR != nil {
			n++
			if oldest.IsZero() || ev.PR.CreatedAt.Before(oldest) {
				oldest = ev.PR.CreatedAt
			}
		}
	}
	// 101 pages of 100, each 7 short.
	if want := 101 * 93; n != want {
		t.Errorf("%d events listed, want %d: every page the feed offers, and no more", n, want)
	}
	feed.mu.Lock()
	requests := feed.requests
	feed.mu.Unlock()
	if requests != 101 {
		t.Errorf("%d requests, want 101: one walk, ended where the feed names no next page", requests)
	}
	feed.mu.Lock()
	if len(feed.unexpected) != 0 {
		t.Errorf("the walk asked with a parameter it must not send: %v", feed.unexpected[0])
	}
	feed.mu.Unlock()
	if capture.countContaining(slog.LevelWarn, "none (a full listing)") != 1 {
		t.Error("the warning of a full listing does not say that no date filter was sent")
	}
	if got := capture.count(slog.LevelWarn); got != 1 {
		t.Fatalf("%d warnings, want exactly 1 for a walk that ended at the feed's limit", got)
	}
	if capture.countContaining(slog.LevelWarn, oldest.UTC().Format(time.RFC3339)) != 1 {
		t.Errorf("the warning does not name the oldest entry reached (%s)", oldest.UTC().Format(time.RFC3339))
	}
}

// A walk that ends before the limit is complete, and says nothing. That
// includes one that ends on page 100: the feed would have named page 101
// had there been more (9,901 to 10,000 entries). Past that, a feed of
// 10,001 to 10,100 entries ends on page 101 as a longer one does, and the
// two cannot be told apart: it warns.
func TestProjectEventsBelowTheOffsetLimitAreCompleteAndQuiet(t *testing.T) {
	d := func(n int) time.Time { return time.Date(2026, 12, n, 0, 0, 0, 0, time.UTC) }
	for _, total := range []int{1, 250, 9900, 9901, 10000} {
		feed := &feedServer{cap: 10000}
		feed.events = eventsOn(d(16), total, 900000)
		client, capture := newTestClientWithCapture(t, feed)
		n := 0
		for ev, err := range client.ListRepoEvents(context.Background(), "g", "p", time.Time{}) {
			if err != nil {
				t.Fatal(err)
			}
			if ev.PR != nil {
				n++
			}
		}
		if n != total {
			t.Errorf("%d of %d events listed", n, total)
		}
		if got := capture.count(slog.LevelWarn); got != 0 {
			t.Errorf("%d warnings for a complete walk of %d entries", got, total)
		}
	}
}

// An incremental walk says in its warning what it asked for.
func TestProjectEventsWarningNamesTheDateFilterSent(t *testing.T) {
	feed := &feedServer{cap: 10000}
	feed.events = eventsOn(time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC), 10050, 900000)
	client, capture := newTestClientWithCapture(t, feed)
	since := time.Date(2026, 12, 15, 9, 0, 0, 0, time.UTC)
	for _, err := range client.ListRepoEvents(context.Background(), "g", "p", since) {
		if err != nil {
			t.Fatal(err)
		}
	}
	if capture.countContaining(slog.LevelWarn, "2026-12-13") != 1 {
		t.Error("the warning does not name the `after` day the walk sent (2026-12-13, two days before since)")
	}
}

// A walk that ends at the limit having been served nothing it can date
// (every entry of its pages filtered out) still says so.
func TestProjectEventsWarnAtTheLimitEvenWithNothingServed(t *testing.T) {
	feed := &feedServer{cap: 10000, short: 100}
	feed.events = eventsOn(time.Date(2026, 12, 16, 0, 0, 0, 0, time.UTC), 20000, 900000)
	client, capture := newTestClientWithCapture(t, feed)
	for _, err := range client.ListRepoEvents(context.Background(), "g", "p", time.Time{}) {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := capture.count(slog.LevelWarn); got != 1 {
		t.Errorf("%d warnings, want 1: the walk ended at the limit", got)
	}
}

func (h *captureHandler) count(level slog.Level) int {
	return h.countContaining(level, "")
}

// countContaining counts the records at level whose message or attribute
// values contain text.
func (h *captureHandler) countContaining(level slog.Level, text string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, l := range h.logs {
		if l.level != level {
			continue
		}
		hit := strings.Contains(l.message, text)
		for _, v := range l.attrs {
			if s, ok := v.(string); ok && strings.Contains(s, text) {
				hit = true
			}
		}
		if hit {
			n++
		}
	}
	return n
}
