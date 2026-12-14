// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// Review 25, L2. The store's rename answers that write nothing (the row
// was merged away, or it belongs to another numbered account) are counted
// once per run in the closing INFO line, not logged per contributor as a
// failure.
func TestBreadthCountsTheRenamesTheStoreDidNotWrite(t *testing.T) {
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case strings.HasPrefix(r.URL.Path, "/users/gone"), strings.HasPrefix(r.URL.Path, "/users/theirs"):
			w.WriteHeader(http.StatusNotFound)
			fmt.Fprint(w, `{"message": "Not Found"}`)
		case r.URL.Path == "/user/801":
			fmt.Fprint(w, `{"login": "gone-new"}`)
		case r.URL.Path == "/user/802":
			fmt.Fprint(w, `{"login": "theirs-new"}`)
		default:
			fmt.Fprint(w, "[]")
		}
	})
	contribs := breadthFixture(3)
	contribs[0].Login, contribs[0].GHUserID = "gone", 801
	contribs[1].Login, contribs[1].GHUserID = "theirs", 802
	store := &fakeBreadthStore{contributors: contribs, renameErrFor: map[string]error{
		contribs[0].ID: fmt.Errorf("wrapped: %w", db.ErrContributorRowIsDeleted),
		contribs[1].ID: db.ErrContributorIsAnotherAccount,
	}}
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	worker := NewBreadthWorkerWithHTTP(store, platform.NewHTTPClient(server.URL, platform.NewKeyPool([]string{"t"}, logger), logger, platform.AuthGitHub), logger)
	result, err := worker.Run(context.Background(), len(contribs), time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if result.RenamesNotWritten != 2 {
		t.Errorf("RenamesNotWritten = %d, want 2", result.RenamesNotWritten)
	}
	out := logs.String()
	if strings.Contains(out, "failed to persist rename") {
		t.Errorf("a rename the store answered without writing was logged as a failure:\n%s", out)
	}
	if !strings.Contains(out, "renames_not_written_row_merged_or_another_account=2") {
		t.Errorf("the run's closing line does not count them:\n%s", out)
	}
}
