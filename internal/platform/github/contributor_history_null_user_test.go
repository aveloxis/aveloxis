// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// A history query has everything under `user`. Before 0.29.339 a null user
// decoded as "no contribution years" (the meta query) or "no activity" (a
// window), whatever error GitHub attached to it, and the sweep stamped the
// contributor as backfilled for the re-audit interval. Only an error of the
// forge's-answer class (NOT_FOUND here; FORBIDDEN is pinned at the parser)
// says something about the account; anything else is a fetch that failed.
func TestHistoryMetaTellsADeletedAccountFromAnUnansweredQuery(t *testing.T) {
	for name, tc := range map[string]struct {
		body           string
		wantDefinitive bool
	}{
		"deleted account": {
			`{"data":{"user":null},"errors":[{"type":"NOT_FOUND","path":["user"],"message":"Could not resolve to a User with the login of 'gone'."}]}`, true},
		"another error on the user": {
			`{"data":{"user":null},"errors":[{"type":"INTERNAL","path":["user"],"message":"Something broke"}]}`, false},
		"null user with no error": {
			`{"data":{"user":null}}`, false},
		"null contributions collection": {
			`{"data":{"user":{"createdAt":"2010-08-29T16:25:48Z","contributionsCollection":null}},"errors":[{"type":"INTERNAL","path":["user","contributionsCollection"],"message":"Something broke"}]}`, false},
		// 0.30.3 (external review of PR #270, finding 1): NOT_FOUND on the
		// account decides only alone. Beside another error the query
		// failed, and the sweep must not stamp the account done.
		"NOT_FOUND, then a pathless INTERNAL": {
			`{"data":{"user":null},"errors":[{"type":"NOT_FOUND","path":["user"],"message":"Could not resolve"},{"type":"INTERNAL","message":"Something went wrong."}]}`, false},
		"NOT_FOUND beside an error under the account": {
			`{"data":{"user":null},"errors":[{"type":"NOT_FOUND","path":["user"],"message":"Could not resolve"},{"type":"INTERNAL","path":["user","contributionsCollection"],"message":"x"}]}`, false},
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newHistoryTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, tc.body)
			})
			_, years, err := client.FetchContributorHistoryMeta(t.Context(), "gone")
			if err == nil {
				t.Fatalf("no error, years = %v: the sweep reads this as an account with nothing to fetch and stamps it", years)
			}
			if got := platform.IsDefinitiveAnswer(err); got != tc.wantDefinitive {
				t.Errorf("IsDefinitiveAnswer(%v) = %v, want %v", err, got, tc.wantDefinitive)
			}
			if tc.wantDefinitive && !errors.Is(err, platform.ErrNotFound) {
				t.Errorf("err = %v; a deleted account is platform.ErrNotFound", err)
			}
		})
	}
}

// An account with no contribution years is still an answer, not an error.
func TestHistoryMetaWithNoYearsIsAnAnswer(t *testing.T) {
	client, _ := newHistoryTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"data":{"user":{"createdAt":"2010-08-29T16:25:48Z","contributionsCollection":{"contributionYears":[]}}}}`)
	})
	created, years, err := client.FetchContributorHistoryMeta(t.Context(), "quiet")
	if err != nil || len(years) != 0 || created.Year() != 2010 {
		t.Errorf("created = %v, years = %v, err = %v; want 2010, none, nil", created, years, err)
	}
}

// The same for a window: a null user or a null collection is a failed
// fetch, so nothing is stored for the contributor and nothing is stamped.
func TestHistoryWindowWithANullAnswerFailsTheFetch(t *testing.T) {
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	windows := []HistoryWindow{{From: from, To: from.Add(24 * time.Hour)}} // under the subdivision floor
	for name, body := range map[string]string{
		"account deleted since the meta query": `{"data":{"user":null},"errors":[{"type":"NOT_FOUND","path":["user"],"message":"Could not resolve to a User"}]}`,
		"another error on the user":            `{"data":{"user":null},"errors":[{"type":"INTERNAL","path":["user"],"message":"Something broke"}]}`,
		"null user with no error":              `{"data":{"user":null}}`,
		"null contributions collection":        `{"data":{"user":{"contributionsCollection":null}},"errors":[{"type":"INTERNAL","path":["user","contributionsCollection"],"message":"Something broke"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			client, _ := newHistoryTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprint(w, body)
			})
			days, totals, err := client.FetchContributorDailyHistory(t.Context(), "gone", windows)
			if err == nil {
				t.Fatalf("no error (%d days, %d totals): the window is stored as empty and the contributor stamped", len(days), len(totals))
			}
		})
	}
}

// A WIDE window the forge would not answer is halved, like a window that is
// too expensive: a narrower range may be answerable. Failing the contributor on the first unanswered window would leave
// the most active accounts with no history at all, every day, where the old
// code stored the windows that did answer. Only at the floor is it a failed
// fetch. The first query is the unanswered one; the halves succeed.
func TestHistoryWindowTheForgeWouldNotAnswerIsHalved(t *testing.T) {
	for name, unanswered := range map[string]string{
		"null user, errors only under it": `{"data":{"user":null},"errors":[{"type":"INTERNAL","path":["user","contributionsCollection","commitContributionsByRepository",5,"contributions"],"message":"Something broke"}]}`,
		"null user, no error":             `{"data":{"user":null}}`,
		"null contributions collection":   `{"data":{"user":{"contributionsCollection":null}},"errors":[{"type":"INTERNAL","path":["user","contributionsCollection"],"message":"Something broke"}]}`,
	} {
		t.Run(name, func(t *testing.T) {
			var queries atomic.Int64
			client, _ := newHistoryTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				if queries.Add(1) == 1 {
					fmt.Fprint(w, unanswered)
					return
				}
				fmt.Fprint(w, historyResponse(false, false))
			})
			wins := []HistoryWindow{{From: day("2026-01-01"), To: day("2026-06-30")}}
			days, _, err := client.FetchContributorDailyHistory(t.Context(), "busy", wins)
			if err != nil {
				t.Fatalf("the contributor failed on one unanswered wide window: %v", err)
			}
			if queries.Load() != 3 {
				t.Errorf("%d queries, want 3: the wide window, then its two halves", queries.Load())
			}
			if len(days) == 0 {
				t.Error("the halves' activity was not kept")
			}
		})
	}
}

// What is NOT halved: an error on exactly the user. NOT_FOUND is the forge's
// answer that the account is gone (the next claim's meta query stamps it);
// any other error there is a failed account lookup, which a narrower date
// range does not cure. One request, and the fetch fails.
func TestHistoryWindowWithAnErrorOnTheUserItselfIsNotHalved(t *testing.T) {
	for name, tc := range map[string]struct {
		errType      string
		wantNotFound bool
	}{
		"deleted account":   {"NOT_FOUND", true},
		"an INTERNAL error": {"INTERNAL", false},
	} {
		t.Run(name, func(t *testing.T) {
			var queries atomic.Int64
			client, _ := newHistoryTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				queries.Add(1)
				fmt.Fprintf(w, `{"data":{"user":null},"errors":[{"type":%q,"path":["user"],"message":"no"}]}`, tc.errType)
			})
			wins := []HistoryWindow{{From: day("2026-01-01"), To: day("2026-06-30")}}
			_, _, err := client.FetchContributorDailyHistory(t.Context(), "gone", wins)
			if err == nil || errors.Is(err, platform.ErrNotFound) != tc.wantNotFound {
				t.Fatalf("err = %v; want an error, platform.ErrNotFound: %v", err, tc.wantNotFound)
			}
			if queries.Load() != 1 {
				t.Errorf("%d queries, want 1", queries.Load())
			}
		})
	}
	// 0.30.3 round 1 (A2): the account's own error beside another error is
	// a failed fetch (never "gone"), and it is not halved either: there is
	// an error on exactly the user.
	for name, errs := range map[string]string{
		"NOT_FOUND and an INTERNAL on the user":    `[{"type":"NOT_FOUND","path":["user"],"message":"no"},{"type":"INTERNAL","path":["user"],"message":"x"}]`,
		"NOT_FOUND on the user, an INTERNAL under": `[{"type":"NOT_FOUND","path":["user"],"message":"no"},{"type":"INTERNAL","path":["user","contributionsCollection"],"message":"x"}]`,
	} {
		t.Run(name, func(t *testing.T) {
			var queries atomic.Int64
			client, _ := newHistoryTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				queries.Add(1)
				fmt.Fprintf(w, `{"data":{"user":null},"errors":%s}`, errs)
			})
			wins := []HistoryWindow{{From: day("2026-01-01"), To: day("2026-06-30")}}
			_, _, err := client.FetchContributorDailyHistory(t.Context(), "gone", wins)
			if err == nil || platform.IsDefinitiveAnswer(err) {
				t.Fatalf("err = %v; want a failed fetch that is no answer about the account", err)
			}
			if queries.Load() != 1 {
				t.Errorf("%d queries, want 1: a mixed answer on the account is not halved", queries.Load())
			}
		})
	}
}

// A window the forge never answers, however narrow, ends as a failed fetch
// after a bounded walk: the left half each time, down to the floor.
func TestHistoryWindowNeverAnsweredFailsAfterABoundedWalk(t *testing.T) {
	var queries atomic.Int64
	client, _ := newHistoryTestClient(t, func(w http.ResponseWriter, r *http.Request) {
		queries.Add(1)
		fmt.Fprint(w, `{"data":{"user":null}}`)
	})
	wins := []HistoryWindow{{From: day("2026-01-01"), To: day("2026-06-30")}} // 180 days: halves of 90, 45, 22.5, 11.25, 5.6, 2.8, 1.4 days
	_, _, err := client.FetchContributorDailyHistory(t.Context(), "never", wins)
	if err == nil {
		t.Fatal("no error: an unanswered window was stored as empty")
	}
	// 4320 h, 2160, 1080, 540, 270, 135, 67.5, then 33.75 h, under the floor.
	if n := queries.Load(); n != 8 {
		t.Errorf("%d queries, want 8: the wide window and one left half per level down to the 48-hour floor", n)
	}
}

// The halving line says WHY the window was halved (0.30.0): too expensive,
// unanswered or transient, with the error. Without it, a window the halves
// recovered leaves no trace of which shape GitHub sent for that login.
func TestHistoryHalvingLineNamesItsReason(t *testing.T) {
	for want, first := range map[string]string{
		"reason=unanswered":    `{"data":{"user":null},"errors":[{"type":"INTERNAL","path":["user","contributionsCollection","commitContributionsByRepository",5],"message":"Something broke"}]}`,
		"reason=too_expensive": `{"errors":[{"type":"RESOURCE_LIMITS_EXCEEDED","message":"Resource limits for this query exceeded."}]}`,
	} {
		t.Run(want, func(t *testing.T) {
			var queries atomic.Int64
			client, logs := newHistoryTestClient(t, func(w http.ResponseWriter, r *http.Request) {
				if queries.Add(1) == 1 {
					fmt.Fprint(w, first)
					return
				}
				fmt.Fprint(w, historyResponse(false, false))
			})
			wins := []HistoryWindow{{From: day("2026-01-01"), To: day("2026-06-30")}}
			if _, _, err := client.FetchContributorDailyHistory(t.Context(), "busy", wins); err != nil {
				t.Fatal(err)
			}
			var line string
			for _, l := range strings.Split(logs.String(), "\n") {
				if strings.Contains(l, "subdividing window") {
					line = l
				}
			}
			if !strings.Contains(line, want) || !strings.Contains(line, "login=busy") || !strings.Contains(line, "cause=") {
				t.Errorf("the halving line is %q; want %s, the login and the cause", line, want)
			}
		})
	}
}
