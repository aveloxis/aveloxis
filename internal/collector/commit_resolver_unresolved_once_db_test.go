// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// TestUnresolvedAddressIsRecordedOncePerRun (0.30.4, worklist §20 item 11):
// the resolver recorded an unresolved address once per COMMIT, and the
// store's insert is a no-op for an address already there (WHERE NOT
// EXISTS over an unindexed column). On production that was 123 million
// statements since 2026-11-05 for 1,167 new rows, 10.1% of all statement
// time. Now each address is recorded once per run; what the table ends up
// holding is unchanged. (0.30.5: the write is store.RecordUnresolvedEmail,
// which also carries GitHub's "no account" stamp; the answer served
// here names no commit, so nothing is stamped and each address gets its
// first-seen row.)
func TestUnresolvedAddressIsRecordedOncePerRun(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("integration: set AVELOXIS_TEST_DB to run")
	}
	ctx := context.Background()
	lg := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError}))
	store, err := db.NewPostgresStore(ctx, dsn, lg)
	if err != nil {
		t.Fatalf("store: %v", err)
	}
	t.Cleanup(store.Close)
	pool, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)

	const repoGit = "https://github.com/_av_cr_once/repo"
	emails := []string{"_av_cr_once_a@example.com", "_av_cr_once_a@example.com", "_av_cr_once_a@example.com", "_av_cr_once_a@example.com", "_av_cr_once_b@example.com"}
	cleanup := func() {
		pool.Exec(ctx, `DELETE FROM aveloxis_data.commits WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git = $1)`, repoGit)
		pool.Exec(ctx, `DELETE FROM aveloxis_data.repos WHERE repo_git = $1`, repoGit)
		pool.Exec(ctx, `DELETE FROM aveloxis_data.unresolved_commit_emails WHERE left(email, 12) = '_av_cr_once_'`)
	}
	cleanup()
	t.Cleanup(cleanup)
	var repoID int64
	if err := pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (platform_id, repo_git, repo_owner, repo_name)
		VALUES (1, $1, '_av_cr_once', 'repo') RETURNING repo_id`, repoGit).Scan(&repoID); err != nil {
		t.Fatalf("seed repo: %v", err)
	}
	for i, e := range emails {
		if _, err := pool.Exec(ctx, `INSERT INTO aveloxis_data.commits (repo_id, cmt_commit_hash, cmt_author_raw_email, cmt_author_email)
			VALUES ($1, $2, $3, $3)`, repoID, fmt.Sprintf("%040x", 0xa110+i), e); err != nil {
			t.Fatalf("seed commit: %v", err)
		}
	}

	keys := platform.NewKeyPool([]string{"x"}, lg)
	r := NewCommitResolver(store, keys, "", lg)
	// The commit lookup answers: no account linked to the author or committer.
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"author":null,"committer":null,"commit":{"author":{"name":"x","email":"x"}}}`)
	}))
	defer ts.Close()
	r.http = platform.NewHTTPClient(ts.URL, keys, lg, platform.AuthGitHub)
	r.searchClient = &fakeSearchClient{} // both searches answer no match
	recorded := map[string]int{}
	inner := r.recordUnresolved
	r.recordUnresolved = func(ctx context.Context, email string, tried bool) error {
		recorded[email]++
		if tried {
			t.Errorf("%s was stamped: the commit lookup's answer did not name the commit asked about", email)
		}
		return inner(ctx, email, tried)
	}

	res, err := r.ResolveCommits(ctx, repoID, "_av_cr_once", "repo")
	if err != nil {
		t.Fatalf("ResolveCommits: %v", err)
	}
	if res.Unresolved != len(emails) {
		t.Fatalf("unresolved = %d, want %d (every commit stays unresolved)", res.Unresolved, len(emails))
	}
	if recorded["_av_cr_once_a@example.com"] != 1 || recorded["_av_cr_once_b@example.com"] != 1 || len(recorded) != 2 {
		t.Fatalf("addresses recorded = %v, want each once", recorded)
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.unresolved_commit_emails WHERE left(email, 12) = '_av_cr_once_'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("unresolved_commit_emails rows = %d, want 2", n)
	}
}
