// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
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
