// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// A skip-class answer (404, 410, 409) on a LATER page of a listing
// truncates it (0.30.3, worklist §16.11, external review of PR #270, finding
// 9). Every listing loop breaks on a skip, so the pages already read were
// taken as the whole listing: a green job, and last_collected moved past the
// pages never listed. On the FIRST page the same answer is still the skip it
// was (an endpoint the repository does not have), so nothing that used to
// end quietly with no rows fails now. A 403 is not in the rule (operator,
// 2026-12-18; TestALaterPage403StaysASkipAndNamesItsKey).
func TestALaterPageThatIsNotThereTruncatesTheListing(t *testing.T) {
	statuses := map[string]int{
		"404": http.StatusNotFound,
		"410": http.StatusGone,
		"409": http.StatusConflict,
		"451": http.StatusUnavailableForLegalReasons, // round 3, 3A-6
		"403": http.StatusForbidden,                  // page 1 only: page 2 is the next test
	}
	forges := map[string]struct {
		style AuthStyle
		next  func(w http.ResponseWriter, base string)
		walk  func(c *HTTPClient, path string) (int, error)
	}{
		"github": {AuthGitHub, func(w http.ResponseWriter, base string) {
			w.Header().Set("Link", fmt.Sprintf(`<%s/list?page=2>; rel="next"`, base))
		}, func(c *HTTPClient, path string) (int, error) {
			n := 0
			for _, err := range PaginateGitHub[map[string]any](t.Context(), c, path) {
				if err != nil {
					return n, err
				}
				n++
			}
			return n, nil
		}},
		"gitlab": {AuthGitLab, func(w http.ResponseWriter, base string) {
			w.Header().Set("X-Next-Page", "2")
		}, func(c *HTTPClient, path string) (int, error) {
			n := 0
			for _, err := range PaginateGitLab[map[string]any](t.Context(), c, path) {
				if err != nil {
					return n, err
				}
				n++
			}
			return n, nil
		}},
	}
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))
	for forge, f := range forges {
		for name, status := range statuses {
			if status != http.StatusForbidden {
				t.Run(forge+" "+name+" on page 2", func(t *testing.T) {
					laterPageTruncates(t, f.style, f.next, f.walk, status)
				})
			}
			t.Run(forge+" "+name+" on page 1", func(t *testing.T) {
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.WriteHeader(status)
					_, _ = io.WriteString(w, `{"message":"Not Found"}`)
				}))
				t.Cleanup(srv.Close)
				c := NewHTTPClient(srv.URL, NewKeyPool([]string{"t"}, quiet), quiet, f.style)
				n, err := f.walk(c, "/list?per_page=2")
				if n != 0 || err == nil || errors.Is(err, ErrListingTruncated) || ClassifyError(err) != ClassSkip {
					t.Fatalf("items %d, err %v (class %v); want no item and the skip it always was", n, err, ClassifyError(err))
				}
			})
		}
	}
}

// walkWithPage2 runs a two-page listing whose page 2 is answered by page2,
// on the forge whose next-page header next sets, and returns how many items
// came before the end, the log, and the error.
func walkWithPage2(t *testing.T, style AuthStyle, next func(http.ResponseWriter, string), walk func(*HTTPClient, string) (int, error), page2 func(http.ResponseWriter)) (int, string, error) {
	t.Helper()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "2" {
			page2(w)
			return
		}
		next(w, srv.URL)
		_, _ = io.WriteString(w, `[{"id":1},{"id":2}]`)
	}))
	t.Cleanup(srv.Close)
	c := NewHTTPClient(srv.URL, NewKeyPool([]string{"t"}, logger), logger, style)
	n, err := walk(c, "/list?per_page=2")
	return n, logs.String(), err
}

func laterPageTruncates(t *testing.T, style AuthStyle, next func(http.ResponseWriter, string), walk func(*HTTPClient, string) (int, error), status int) {
	t.Helper()
	n, _, err := walkWithPage2(t, style, next, walk, func(w http.ResponseWriter) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, `{"message":"Not Found"}`)
	})
	if n != 2 {
		t.Errorf("items before the error = %d, want page 1's 2", n)
	}
	if !errors.Is(err, ErrListingTruncated) || ClassifyError(err) != ClassFatal {
		t.Fatalf("err = %v (class %v); want ErrListingTruncated, ClassFatal: the pages read are not the listing", err, ClassifyError(err))
	}
}

func githubWalk(c *HTTPClient, path string) (int, error) {
	n := 0
	for _, err := range PaginateGitHub[map[string]any](context.Background(), c, path) {
		if err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

func githubNext(w http.ResponseWriter, base string) {
	w.Header().Set("Link", fmt.Sprintf(`<%s/list?page=2>; rel="next"`, base))
}

func gitlabWalk(c *HTTPClient, path string) (int, error) {
	n := 0
	for _, err := range PaginateGitLab[map[string]any](context.Background(), c, path) {
		if err != nil {
			return n, err
		}
		n++
	}
	return n, nil
}

func gitlabNext(w http.ResponseWriter, _ string) { w.Header().Set("X-Next-Page", "2") }

// A 403 on a later page is NOT in the rule (operator, 2026-12-18, round 2
// 2B-1): every page leases its own key, and a key the forge refuses (a
// suspended account, a token without SSO for a SAML organization) answers
// 403 while the others read the repository, so truncating would fail a long
// listing on every cycle. It ends the listing as the skip it was, and logs a
// WARN whose error names the key, so a bad key can be found and removed.
// The 403 for later pages is on the 0.31.0 worklist.
func TestALaterPage403StaysASkipAndNamesItsKey(t *testing.T) {
	for forge, f := range map[string]struct {
		style AuthStyle
		next  func(http.ResponseWriter, string)
		walk  func(*HTTPClient, string) (int, error)
	}{"github": {AuthGitHub, githubNext, githubWalk}, "gitlab": {AuthGitLab, gitlabNext, gitlabWalk}} {
		t.Run(forge, func(t *testing.T) {
			n, logs, err := walkWithPage2(t, f.style, f.next, f.walk, func(w http.ResponseWriter) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"message":"Resource not accessible"}`)
			})
			if n != 2 || err == nil || errors.Is(err, ErrListingTruncated) || ClassifyError(err) != ClassSkip {
				t.Fatalf("items %d, err %v (class %v); want page 1's 2 and the skip", n, err, ClassifyError(err))
			}
			if !strings.Contains(err.Error(), "token_hash "+TokenHash("t")) {
				t.Errorf("the 403 does not name its key: %v", err)
			}
			if !strings.Contains(logs, "level=WARN") || !strings.Contains(logs, "a later page of a listing answered 403") {
				t.Errorf("no WARN for a later-page 403:\n%s", logs)
			}
		})
		// A FIRST-page 403 is the plain skip (a private repository, a
		// missing scope): no later-page WARN (round 3, 3A-6).
		t.Run(forge+" first page", func(t *testing.T) {
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, nil))
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusForbidden)
				_, _ = io.WriteString(w, `{"message":"Resource not accessible"}`)
			}))
			t.Cleanup(srv.Close)
			c := NewHTTPClient(srv.URL, NewKeyPool([]string{"t"}, logger), logger, f.style)
			if n, err := f.walk(c, "/list?per_page=2"); n != 0 || ClassifyError(err) != ClassSkip {
				t.Fatalf("items %d, err %v; want the plain skip", n, err)
			}
			if strings.Contains(logs.String(), "a later page of a listing answered 403") {
				t.Errorf("a first-page 403 logged the later-page WARN:\n%s", logs.String())
			}
		})
	}
}

// What still ends a listing quietly after page 1 (round 2, 2B-3): GitHub's
// pagination cap (a 422 "Only the first 1000") and a 204. Both end the walk
// before the later-page rule, and the cap's early return is now what keeps
// such a listing from failing every cycle (v0.20.19's /releases shape).
func TestALaterPageCapOrNoContentEndsQuietly(t *testing.T) {
	for name, page2 := range map[string]func(http.ResponseWriter){
		"422 pagination cap": func(w http.ResponseWriter) {
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"message":"In order to keep the API fast for everyone, pagination is limited for this resource. Only the first 1000 results are available."}`)
		},
		"204": func(w http.ResponseWriter) { w.WriteHeader(http.StatusNoContent) },
	} {
		t.Run(name, func(t *testing.T) {
			n, _, err := walkWithPage2(t, AuthGitHub, githubNext, githubWalk, page2)
			if n != 2 || err != nil {
				t.Fatalf("items %d, err %v; want page 1's 2 and a quiet end", n, err)
			}
		})
	}
}
