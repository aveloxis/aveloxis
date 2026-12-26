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
)

// failureLogs returns the WARN and ERROR lines the handler captured.
func (h *captureHandler) failureLogs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []string
	for _, e := range h.logs {
		if e.level >= slog.LevelWarn {
			out = append(out, e.level.String()+" "+e.message)
		}
	}
	return out
}

// A stop that arrives while FetchRepoInfo reads a count is not a count that
// is unavailable. The read's error was logged as one, at WARN, and the
// function went on to return a snapshot with the counts marked unknown and
// no error, built from requests on a context that had ended. A stop returns
// the context's error and no snapshot, and logs no failure.
func TestFetchRepoInfoStoppedDuringACountLogsNoFailure(t *testing.T) {
	for name, probe := range map[string]string{
		"the issue statistics":     "/issues_statistics",
		"the merge request counts": "/merge_requests",
	} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			healthy := (&countsRouterState{mode: "healthy"}).handler()
			client, capture := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, probe) {
					cancel()             // the stop arrives while this request is in flight
					<-r.Context().Done() // and the client hangs up
					return
				}
				healthy.ServeHTTP(w, r)
			}))
			info, err := client.FetchRepoInfo(ctx, "owner", "repo")
			if !errors.Is(err, context.Canceled) {
				t.Errorf("FetchRepoInfo stopped during %s: error %v; want the context's cancellation", name, err)
			}
			if info != nil {
				t.Errorf("FetchRepoInfo stopped during %s returned a snapshot (issues unknown %v, pull requests unknown %v); want none: its later reads ran on a context that had ended",
					name, info.IssuesCountUnknown, info.PRCountUnknown)
			}
			if logs := capture.failureLogs(); len(logs) > 0 {
				t.Errorf("a stop during %s was logged as a failure: %q", name, logs)
			}
		})
	}
}

// A count the forge refuses while the context is alive is still said, in the
// same words, and the snapshot is still returned with that count unknown.
func TestFetchRepoInfoRefusedCountIsStillLogged(t *testing.T) {
	for mode, want := range map[string]struct {
		message                  string
		issuesUnknown, prUnknown bool
	}{
		"issues-forbidden": {"WARN issue statistics unavailable — issue counts marked unknown, prior snapshot's counts carry forward", true, false},
		"merged-forbidden": {"WARN merge request count unavailable — PR counts marked unknown, prior snapshot's counts carry forward", false, true},
	} {
		client, capture := newTestClientWithCapture(t, (&countsRouterState{mode: mode}).handler())
		info, err := client.FetchRepoInfo(context.Background(), "owner", "repo")
		if err != nil || info == nil {
			t.Fatalf("%s: FetchRepoInfo = (%v, %v); want a snapshot and no error", mode, info, err)
		}
		if info.IssuesCountUnknown != want.issuesUnknown || info.PRCountUnknown != want.prUnknown {
			t.Errorf("%s: issues unknown %v, pull requests unknown %v; want %v and %v", mode, info.IssuesCountUnknown, info.PRCountUnknown, want.issuesUnknown, want.prUnknown)
		}
		if logs := capture.failureLogs(); len(logs) != 1 || logs[0] != want.message {
			t.Errorf("%s: failure logs %q; want the one line %q", mode, logs, want.message)
		}
	}
}
