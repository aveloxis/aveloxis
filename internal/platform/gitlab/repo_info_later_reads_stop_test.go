// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"testing"
)

// FetchRepoInfo makes three reads after the counts: the GraphQL count of
// merge requests where the REST count has no total, the community files and
// the languages. A stop during one of them was taken for that read failing:
// the function went on, on a context that had ended, and returned a snapshot
// with no error, its later fields empty. A stop returns the context's error
// and no snapshot, as it does during the counts.

// logsAt returns the messages the handler captured at one level.
func (h *captureHandler) logsAt(level slog.Level) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, e := range h.logs {
		if e.level == level {
			out = append(out, e.message)
		}
	}
	return out
}

// timesAt returns how many lines at one level carry exactly message.
func (h *captureHandler) timesAt(level slog.Level, message string) int {
	n := 0
	for _, line := range h.logsAt(level) {
		if line == message {
			n++
		}
	}
	return n
}

// The lines FetchRepoInfo writes when one of its later reads fails.
const (
	graphQLCountFailedLine = "merge request counts unavailable (above GitLab's 10,000-record X-Total limit and GraphQL count failed) — PR counts marked unknown, prior snapshot's counts carry forward"
	languagesFailedLine    = "GitLab languages endpoint failed (non-fatal)"
)

// laterReads are the three reads, each with the mode of the counts router
// that reaches it and the part of the request path that names it.
var laterReads = []struct {
	name, mode, path string
}{
	{"the GraphQL count of merge requests", "no-x-total-graphql", "/api/graphql"},
	{"the community files", "healthy", "/repository/tree"},
	{"the languages", "healthy", "/languages"},
}

func TestFetchRepoInfoStoppedDuringALaterReadReturnsNoSnapshot(t *testing.T) {
	for _, read := range laterReads {
		t.Run(read.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			router := (&countsRouterState{mode: read.mode}).handler()
			reached := false
			client, capture := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, read.path) {
					reached = true
					// The server sees the client hang up only once the
					// request's body is read (the GraphQL count is a POST).
					_, _ = io.Copy(io.Discard, r.Body)
					cancel()             // the stop arrives while this request is in flight
					<-r.Context().Done() // and the client hangs up
					return
				}
				router.ServeHTTP(w, r)
			}))
			info, err := client.FetchRepoInfo(ctx, "owner", "repo")
			if !reached {
				t.Fatalf("FetchRepoInfo never made the request for %s: the test did not stop it there", read.name)
			}
			if !errors.Is(err, context.Canceled) {
				t.Errorf("FetchRepoInfo stopped during %s: error %v; want the context's cancellation", read.name, err)
			}
			if info != nil {
				t.Errorf("FetchRepoInfo stopped during %s returned a snapshot (pull requests unknown %v, languages %v); want none: what it read after the stop ran on a context that had ended",
					read.name, info.PRCountUnknown, info.Languages)
			}
			if logs := capture.failureLogs(); len(logs) > 0 {
				t.Errorf("a stop during %s was logged as a failure: %q", read.name, logs)
			}
			for _, line := range capture.logsAt(slog.LevelInfo) {
				if line == graphQLCountFailedLine || line == languagesFailedLine {
					t.Errorf("a stop during %s was said as a read that failed: %q", read.name, line)
				}
			}
		})
	}
}

// refusing answers 403 for the requests whose path holds part, and hands the
// rest to next.
func refusing(part string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, part) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte(`{"message":"403 Forbidden"}`))
			return
		}
		next.ServeHTTP(w, r)
	})
}

// Each of the three reads failing while the context is alive behaves as it
// did: the snapshot is returned with no error, the read's part of it empty
// or unknown, and the read's own line, where it has one, is written.
func TestFetchRepoInfoLaterReadThatFailsStillReturnsItsSnapshot(t *testing.T) {
	t.Run("the GraphQL count of merge requests", func(t *testing.T) {
		// The router's GraphQL answer for a project it does not show is a
		// null project, which the count reads as a failure.
		client, capture := newTestClientWithCapture(t, (&countsRouterState{mode: "no-x-total"}).handler())
		info, err := client.FetchRepoInfo(context.Background(), "owner", "repo")
		if err != nil || info == nil {
			t.Fatalf("FetchRepoInfo = (%v, %v); want a snapshot and no error", info, err)
		}
		if !info.PRCountUnknown || info.PRCount != 0 {
			t.Errorf("pull requests unknown %v, count %d; want unknown and no count", info.PRCountUnknown, info.PRCount)
		}
		if n := capture.timesAt(slog.LevelInfo, graphQLCountFailedLine); n != 1 {
			t.Errorf("the line %q was written %d times at INFO; want once: %q", graphQLCountFailedLine, n, capture.logsAt(slog.LevelInfo))
		}
		if logs := capture.failureLogs(); len(logs) > 0 {
			t.Errorf("failure logs %q; want none: this line is written at INFO", logs)
		}
	})
	t.Run("the community files", func(t *testing.T) {
		client, capture := newTestClientWithCapture(t, refusing("/repository/tree", (&countsRouterState{mode: "healthy"}).handler()))
		info, err := client.FetchRepoInfo(context.Background(), "owner", "repo")
		if err != nil || info == nil {
			t.Fatalf("FetchRepoInfo = (%v, %v); want a snapshot and no error", info, err)
		}
		if info.ChangelogFile != "" || info.ContributingFile != "" || info.CodeOfConductFile != "" || info.SecurityIssueFile != "" {
			t.Errorf("community files %q %q %q %q; want none read", info.ChangelogFile, info.ContributingFile, info.CodeOfConductFile, info.SecurityIssueFile)
		}
		if info.PRCount != 6 || info.IssuesCount != 9 {
			t.Errorf("pull requests %d, issues %d; want the counts read before it, 6 and 9", info.PRCount, info.IssuesCount)
		}
		if logs := capture.failureLogs(); len(logs) > 0 {
			t.Errorf("failure logs %q; want none", logs)
		}
	})
	t.Run("the languages", func(t *testing.T) {
		client, capture := newTestClientWithCapture(t, refusing("/languages", (&countsRouterState{mode: "healthy"}).handler()))
		info, err := client.FetchRepoInfo(context.Background(), "owner", "repo")
		if err != nil || info == nil {
			t.Fatalf("FetchRepoInfo = (%v, %v); want a snapshot and no error", info, err)
		}
		if info.Languages != nil || info.PrimaryLanguage != "" {
			t.Errorf("languages %v, primary %q; want none read", info.Languages, info.PrimaryLanguage)
		}
		if info.PRCount != 6 || info.IssuesCount != 9 {
			t.Errorf("pull requests %d, issues %d; want the counts read before it, 6 and 9", info.PRCount, info.IssuesCount)
		}
		if n := capture.timesAt(slog.LevelInfo, languagesFailedLine); n != 1 {
			t.Errorf("the line %q was written %d times at INFO; want once: %q", languagesFailedLine, n, capture.logsAt(slog.LevelInfo))
		}
		if logs := capture.failureLogs(); len(logs) > 0 {
			t.Errorf("failure logs %q; want none: this line is written at INFO", logs)
		}
	})
}

// A snapshot read whole, with the context alive, carries what each of the
// three reads answered.
func TestFetchRepoInfoReadsTheThreeLaterReads(t *testing.T) {
	router := (&countsRouterState{mode: "no-x-total-graphql"}).handler()
	client, capture := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/repository/tree"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"name":"CONTRIBUTING.md","type":"blob"},{"name":"SECURITY.md","type":"blob"}]`))
		case strings.HasSuffix(r.URL.Path, "/languages"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"Go":84.5,"Shell":15.5}`))
		default:
			router.ServeHTTP(w, r)
		}
	}))
	info, err := client.FetchRepoInfo(context.Background(), "owner", "repo")
	if err != nil || info == nil {
		t.Fatalf("FetchRepoInfo = (%v, %v); want a snapshot and no error", info, err)
	}
	if info.PRCountUnknown || info.PRsOpen != 232 || info.PRsClosed != 834 || info.PRsMerged != 8400 {
		t.Errorf("pull requests unknown %v, %d open, %d closed, %d merged; want the GraphQL counts 232, 834 and 8400",
			info.PRCountUnknown, info.PRsOpen, info.PRsClosed, info.PRsMerged)
	}
	if info.ContributingFile != "present" || info.SecurityIssueFile != "present" || info.ChangelogFile != "" {
		t.Errorf("community files: contributing %q, security %q, changelog %q; want the two present and no changelog",
			info.ContributingFile, info.SecurityIssueFile, info.ChangelogFile)
	}
	if info.PrimaryLanguage != "Go" || info.Languages["Go"] != 8450 || info.Languages["Shell"] != 1550 {
		t.Errorf("languages %v, primary %q; want Go 8450, Shell 1550 and Go first", info.Languages, info.PrimaryLanguage)
	}
	if logs := capture.failureLogs(); len(logs) > 0 {
		t.Errorf("failure logs %q; want none", logs)
	}
}
