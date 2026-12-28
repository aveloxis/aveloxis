// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/aveloxis/aveloxis/internal/platform"
)

// TestCommitLookupNotFoundIsTheSentinel — old problem O4 (SR-5):
// githubCommitLookup read any error whose TEXT contained "not found" as a
// definitive 404 ("commit not on GitHub", nil, nil). A 422 whose URL
// happened to contain those words was swallowed that way — a rejected
// request read as a definitive answer. Only platform.ErrNotFound is "not
// on GitHub"; anything else is returned. Since 0.30.5 the 404 is its own
// outcome (lookupNotOnForge), told apart from a 200 with no linked author.
func TestCommitLookupNotFoundIsTheSentinel(t *testing.T) {
	lg := slog.New(slog.NewTextHandler(io.Discard, nil))
	for _, tc := range []struct {
		name    string
		status  int
		sha     string
		wantErr bool
	}{
		{"404 is not on GitHub", http.StatusNotFound, "abc123", false},
		{"422 whose URL contains the words", http.StatusUnprocessableEntity, "abc not found", true},
	} {
		keys := platform.NewKeyPool([]string{"x"}, lg)
		r := NewCommitResolver(nil, keys, "", lg)
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) { w.WriteHeader(tc.status) }))
		r.http = platform.NewHTTPClient(ts.URL, keys, lg, platform.AuthGitHub)
		got, err := r.githubCommitLookup(context.Background(), "o", "r", tc.sha)
		ts.Close()
		wantOutcome := lookupNotOnForge
		if tc.wantErr {
			wantOutcome = 0
		}
		if (err != nil) != tc.wantErr || got.outcome != wantOutcome || got.author != (ghCommitAuthor{}) {
			t.Errorf("%s: outcome=%d author=%+v err=%v; want error=%v, outcome %d and no author", tc.name, got.outcome, got.author, err, tc.wantErr, wantOutcome)
		}
	}
}
