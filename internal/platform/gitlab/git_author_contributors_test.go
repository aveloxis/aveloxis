// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// TestListContributorsNeverYieldsAGitAuthorNameAsLogin pins the operator's
// decision of 2026-11-29: cntrb_login holds a forge username, never a
// person's name. GitLab's /repository/contributors gives a git author NAME
// and an address, no username and no user id. Such an entry is yielded with
// an empty Login (the name in FullName, the address in Email), and an entry
// with no address a person can be known by (none, a GitHub noreply address,
// an automated sender's) is not yielded at all: a name alone identifies
// nobody (SR-6). The project members of the first half of the listing, who
// have ids and usernames, are yielded exactly as before.
func TestListContributorsNeverYieldsAGitAuthorNameAsLogin(t *testing.T) {
	client := testClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasSuffix(r.URL.Path, "/members/all"):
			_, _ = w.Write([]byte(`[
				{"id":11,"username":"alex","name":"Alex Smith","state":"active","avatar_url":"https://gitlab.example/a.png","web_url":"https://gitlab.example/alex","access_level":50},
				{"id":12,"username":"dev","name":"Dev User","state":"blocked","avatar_url":"","web_url":"https://gitlab.example/dev","access_level":30}]`))
		case strings.HasSuffix(r.URL.Path, "/repository/contributors"):
			_, _ = w.Write([]byte(`[
				{"name":"Alex Smith","email":"alex@example.org","commits":3},
				{"name":"No Address","email":"  ","commits":1},
				{"name":"Hidden","email":"123+hidden@users.noreply.github.com","commits":1},
				{"name":"A Robot","email":"noreply@example.org","commits":9},
				{"name":"","email":" Padded@Example.org ","commits":2}]`))
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			_ = json.NewEncoder(w).Encode([]struct{}{})
		}
	}))

	var got []model.Contributor
	for c, err := range client.ListContributors(context.Background(), "owner", "repo") {
		if err != nil {
			t.Fatalf("ListContributors: %v", err)
		}
		got = append(got, c)
	}

	// The members, field for field what the listing yielded before the
	// change (recorded from the unchanged code).
	wantMembers := []model.Contributor{
		{Login: "alex", Identities: []model.ContributorIdentity{{
			Platform: model.PlatformGitLab, UserID: 11, Login: "alex", Name: "Alex Smith",
			AvatarURL: "https://gitlab.example/a.png", URL: "https://gitlab.example/alex", IsAdmin: true, State: "active"}}},
		{Login: "dev", Identities: []model.ContributorIdentity{{
			Platform: model.PlatformGitLab, UserID: 12, Login: "dev", Name: "Dev User",
			URL: "https://gitlab.example/dev", State: "blocked"}}},
	}
	// The git authors: no Login, and only those with a usable address.
	wantAuthors := []model.Contributor{
		{Email: "alex@example.org", FullName: "Alex Smith"},
		{Email: "Padded@Example.org"},
	}
	want := append(wantMembers, wantAuthors...)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("ListContributors yielded\n  %+v\nwant\n  %+v", got, want)
	}
	for _, c := range got[len(wantMembers):] {
		if c.Login != "" || len(c.Identities) != 0 {
			t.Errorf("a git author must carry no login and no identity, got %+v", c)
		}
	}
}

// gitContributorsClient is testClient with a logger the test reads, and
// with the 5xx backoff taken out of the wait (the retries still happen).
func gitContributorsClient(t *testing.T, handler http.Handler) (*Client, *bytes.Buffer) {
	t.Helper()
	t.Cleanup(platform.SetServerErrorSleepForTest(func(ctx context.Context, _ time.Duration) error { return ctx.Err() }))
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	var logged bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo}))
	keys := platform.NewKeyPool([]string{"test-token"}, logger)
	return &Client{http: platform.NewHTTPClient(server.URL, keys, logger, platform.AuthGitLab), logger: logger}, &logged
}

// The git contributors half of the listing fails as GitHub's listing does
// (0.29.309, review round 1, IC-2): an error that survived the client's
// retries ends the iterator WITH that error, after the members it had
// yielded, so the staged collector records it (GitHub's ListContributors
// yields every error). Before, every error was logged and swallowed, and the
// listing looked complete. The forge's answer about the project (a 403 for
// a project whose repository the key cannot read, a 404) is still no error:
// it is logged and the listing ends, as the comment always meant. A stop
// ends the listing quietly: no error, no log line.
func TestListContributorsYieldsTheGitContributorsFailure(t *testing.T) {
	members := `[{"id":11,"username":"alex","name":"Alex Smith","state":"active","access_level":30}]`
	listing := func(t *testing.T, ctx context.Context, client *Client) (logins []string, errs []error) {
		t.Helper()
		for c, err := range client.ListContributors(ctx, "owner", "repo") {
			if err != nil {
				errs = append(errs, err)
				continue
			}
			logins = append(logins, c.Login)
		}
		return logins, errs
	}

	t.Run("a failure that survived the retries", func(t *testing.T) {
		var asked int
		client, logged := gitContributorsClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if strings.HasSuffix(r.URL.Path, "/members/all") {
				_, _ = w.Write([]byte(members))
				return
			}
			asked++
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		logins, errs := listing(t, context.Background(), client)
		if !reflect.DeepEqual(logins, []string{"alex"}) {
			t.Errorf("yielded %v before the failure, want the member", logins)
		}
		if len(errs) != 1 || !errors.Is(errs[0], platform.ErrTransient) || platform.ClassifyError(errs[0]) == platform.ClassSkip {
			t.Fatalf("errors yielded %v, want the one transient failure of the git contributors (after %d requests); the log:\n%s", errs, asked, logged)
		}
		if asked < 2 {
			t.Errorf("the git contributors were asked %d times, want the client's retries first", asked)
		}
		// Marked as an optional listing's (0.29.310, review round 2,
		// ID2-F2; the platform's sentinel since 0.29.311, I3-F3): the
		// staged collector records it and does not fail the job for it.
		if !errors.Is(errs[0], platform.ErrOptionalListingFailed) || !strings.HasPrefix(errs[0].Error(), "git contributors: ") {
			t.Errorf("the failure %v is not marked as the git contributors'", errs[0])
		}
	})

	t.Run("a failure of the members is not marked", func(t *testing.T) {
		client, _ := gitContributorsClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		logins, errs := listing(t, context.Background(), client)
		if len(logins) != 0 || len(errs) != 1 || errors.Is(errs[0], platform.ErrOptionalListingFailed) {
			t.Errorf("the members failing: yielded %v and errors %v, want one error that is not the git contributors'", logins, errs)
		}
	})

	t.Run("the forge's answer about the project", func(t *testing.T) {
		for _, status := range []int{http.StatusForbidden, http.StatusNotFound} {
			client, logged := gitContributorsClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				if strings.HasSuffix(r.URL.Path, "/members/all") {
					_, _ = w.Write([]byte(members))
					return
				}
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`{"message":"no"}`))
			}))
			logins, errs := listing(t, context.Background(), client)
			if len(errs) != 0 || !reflect.DeepEqual(logins, []string{"alex"}) {
				t.Errorf("status %d: yielded %v and errors %v, want the member and no error", status, logins, errs)
			}
			if out := logged.String(); !strings.Contains(out, "git contributors") || !strings.Contains(out, "repo=repo") {
				t.Errorf("status %d: the skip is not logged with the project:\n%s", status, out)
			}
		}
	})

	t.Run("a stop", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		client, logged := gitContributorsClient(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if strings.HasSuffix(r.URL.Path, "/members/all") {
				_, _ = w.Write([]byte(members))
				return
			}
			cancel()
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
		}))
		logins, errs := listing(t, ctx, client)
		if len(errs) != 0 || !reflect.DeepEqual(logins, []string{"alex"}) {
			t.Errorf("after a stop: yielded %v and errors %v, want the member and no error", logins, errs)
		}
		if logged.Len() != 0 {
			t.Errorf("a stop was logged:\n%s", logged)
		}
	})
}
