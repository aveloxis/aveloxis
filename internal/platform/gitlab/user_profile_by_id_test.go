// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package gitlab

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// UserProfileByID asks GET /users/:id and hands back the company, the
// location and the id GitLab answered with (0.29.283). A user GitLab does
// not have is the typed not-found, which the enrichment reads as an answer.
func TestUserProfileByIDReadsTheProfileByItsID(t *testing.T) {
	var asked []string
	client, _ := newTestClientWithCapture(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked = append(asked, r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/users/4242":
			_, _ = w.Write([]byte(`{"id":4242,"username":"member","name":"A Member","state":"active","organization":"Example Co","location":"Lisbon","public_email":"m@example.org"}`))
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"message":"404 User Not Found"}`))
		}
	}))
	got, err := client.UserProfileByID(context.Background(), 4242)
	if err != nil {
		t.Fatal(err)
	}
	if got.Company != "Example Co" || got.Location != "Lisbon" {
		t.Errorf("company %q, location %q", got.Company, got.Location)
	}
	if len(got.Identities) != 1 || got.Identities[0].UserID != 4242 || got.Identities[0].Platform != model.PlatformGitLab || got.Identities[0].Login != "member" {
		t.Errorf("identity %+v, want the one GitLab identity GitLab answered with", got.Identities)
	}
	if got.Email != "" || got.Canonical != "" {
		t.Errorf("the profile carries an address (%q, %q); this lookup hands back none", got.Email, got.Canonical)
	}
	if len(asked) != 1 || asked[0] != "/users/4242" {
		t.Errorf("requests %v, want one to /users/4242", asked)
	}
	if _, err := client.UserProfileByID(context.Background(), 7); !errors.Is(err, platform.ErrNotFound) || !platform.IsDefinitiveAnswer(err) {
		t.Errorf("a user GitLab does not have: %v; want the typed not-found, which is an answer", err)
	}
}
