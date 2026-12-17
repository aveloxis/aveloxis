// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package platform

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

// GitLab names the next page in X-Next-Page. A value that is not a page
// number ended the listing as COMPLETE ("", nil), so the job succeeded on
// the pages read so far (0.29.334). An empty header is the last page, as
// before, and so is "0".
func TestNextPageGitLabRejectsAMalformedHeader(t *testing.T) {
	for value, wantErr := range map[string]bool{"": false, "0": false, "3": false, "abc": true, "-2": true, "3x": true} {
		resp := &http.Response{Header: http.Header{}}
		if value != "" {
			resp.Header.Set("X-Next-Page", value)
		}
		next, err := nextPageGitLab(resp, "/projects/1/issues?per_page=100", "https://gitlab.com/api/v4")
		if (err != nil) != wantErr {
			t.Errorf("X-Next-Page %q: next %q, err %v; want an error: %v", value, next, err, wantErr)
		}
		if err != nil {
			if !errors.Is(err, ErrListingTruncated) || ClassifyError(err) != ClassFatal {
				t.Errorf("X-Next-Page %q: %v must be ErrListingTruncated and ClassFatal (the endpoint fails; the window is listed again)", value, err)
			}
		}
		if value == "3" && next == "" {
			t.Error("a valid X-Next-Page gave no continuation")
		}
	}
}

// A next page equal to the page just read cannot advance the walk. The
// listing must stop with an error after reading that page once.
func TestPaginateStopsWhenTheNextPageIsTheCurrentOne(t *testing.T) {
	var calls atomic.Int32
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) <= 4 {
			// Always points back at the request it is answering.
			w.Header().Set("Link", fmt.Sprintf(`<%s%s>; rel="next"`, server.URL, r.URL.RequestURI()))
		}
		_, _ = w.Write([]byte(`[{"id":1}]`))
	}))
	defer server.Close()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	c := NewHTTPClient(server.URL, NewKeyPool([]string{"t"}, logger), logger, AuthGitHub)
	var items int
	var got error
	for _, err := range PaginateGitHub[struct{ ID int }](context.Background(), c, "/x?per_page=100") {
		if err != nil {
			got = err
			break
		}
		items++
	}
	if !errors.Is(got, ErrListingTruncated) {
		t.Fatalf("a self-referring next link: error %v after %d requests and %d items", got, calls.Load(), items)
	}
	if calls.Load() != 1 || items != 1 {
		t.Errorf("%d requests, %d items; want the page read once and then the error", calls.Load(), items)
	}
}
