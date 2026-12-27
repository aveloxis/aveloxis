// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// The host guard at collection (summary/77 §1 item 1; the forge-instances release's decision of
// 2026-09-14, brought forward): a STORED platform-2 repository whose host
// is not the configured GitLab instance runs its git-only phases. Its job
// is recorded not successful, last_error names the host and the fix,
// force_full_collect is set (so the API history is collected in full once
// the server is configured), it is logged at ERROR, and it never reaches
// the GitLab API client or the prelim probe that marks a repository gone.
//
// Gated on AVELOXIS_TEST_DB (scratch DB only).

package scheduler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/config"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// untouchableGitLab is a GitLab client no call may reach: every method but
// the constructor's hook installation is the nil interface's, a panic.
type untouchableGitLab struct{ platform.Client }

func (untouchableGitLab) OnPermanentRedirect(func(from, to string)) {}

func TestAStoredGitLabRepositoryOffTheConfiguredInstanceIsCollectedGitOnly(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := db.RunMigrations(ctx, store, logger); err != nil {
		t.Fatalf("RunMigrations: %v", err)
	}
	raw, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)

	// HEAD answers 404: had prelim probed, the repository would be marked
	// gone. Every request is counted.
	var requests atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method == http.MethodHead {
			requests.Add(1000) // a HEAD is prelim's probe
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	const slug = "_avhostguard_job"
	deleteTestRepos(t, raw, slug)

	// A platform-2 row on a host that is not the configured instance, as a
	// release before the guard stored it (UpsertRepo now stores such a URL
	// as generic git, so the row is written directly).
	url := server.URL + "/" + slug + "/Repo"
	var repoID int64
	if err := raw.QueryRow(ctx, `
		INSERT INTO aveloxis_data.repos (repo_group_id, platform_id, repo_git, repo_name, repo_owner)
		VALUES ((SELECT repo_group_id FROM aveloxis_data.repo_groups ORDER BY repo_group_id LIMIT 1), 2, $1, 'Repo', $2)
		RETURNING repo_id`, url, slug).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	if err := store.EnqueueRepo(ctx, repoID, 0); err != nil {
		t.Fatal(err)
	}

	// The configured GitLab instance is gitlab.com (gitlab.base_url's default).
	s := New(store, nil, untouchableGitLab{}, logger, Config{
		Workers: 1,
		GitLab:  &config.PlatformConfig{BaseURL: platform.PublicGitLabAPIBase},
		Collection: &config.CollectionConfig{
			DaysUntilRecollect: 1,
			RepoCloneDir:       t.TempDir(),
		},
	})
	job, err := store.DequeueNext(ctx, s.workerID, nil)
	if err != nil {
		t.Fatalf("DequeueNext: %v", err)
	}
	for job != nil && job.RepoID != repoID {
		store.CompleteJob(ctx, job.RepoID, false, time.Time{}, time.Hour, 0, 0, 0, 0, 0, 0, 0, 0, "released by host guard test", 1)
		if job, err = store.DequeueNext(ctx, s.workerID, nil); err != nil {
			t.Fatalf("DequeueNext: %v", err)
		}
	}
	if job == nil {
		t.Fatal("could not claim the seeded repo")
	}

	s.runJob(ctx, job) // the untouchable client panics if the API phase runs

	var lastError *string
	var forceFull bool
	var status string
	if err := raw.QueryRow(ctx, `SELECT status, last_error, force_full_collect FROM aveloxis_ops.collection_queue WHERE repo_id = $1`,
		repoID).Scan(&status, &lastError, &forceFull); err != nil {
		t.Fatalf("the queue row is gone (marked gone?): %v", err)
	}
	if lastError == nil || !strings.Contains(*lastError, platform.ErrGitLabHostNotConfigured.Error()) {
		t.Errorf("last_error = %v, want the host guard's refusal", lastError)
	} else {
		host := strings.TrimPrefix(server.URL, "http://")
		for _, want := range []string{host, "gitlab.base_url", "https://gitlab.com",
			// What THIS job did is the job's to say, not the shared text's (B5).
			"prelim and the API phases were skipped", "the git-only phases ran", "force_full_collect is set"} {
			if !strings.Contains(*lastError, want) {
				t.Errorf("last_error %q does not name %q", *lastError, want)
			}
		}
	}
	if !forceFull {
		t.Error("force_full_collect is not set: once the server is configured the API history would be collected incrementally from a last_collected the git-only cycles never earned")
	}
	if status != "queued" {
		t.Errorf("status = %q, want queued (released, not sidelined)", status)
	}
	var gone bool
	if err := raw.QueryRow(ctx, `SELECT COALESCE(repo_archived, FALSE) OR EXISTS (SELECT 1 FROM aveloxis_data.repo_gone_history h WHERE h.repo_id = r.repo_id)
		FROM aveloxis_data.repos r WHERE repo_id = $1`, repoID).Scan(&gone); err != nil {
		t.Fatal(err)
	}
	if gone {
		t.Error("the repository was marked gone")
	}
	if n := requests.Load(); n >= 1000 {
		t.Errorf("prelim probed the repository (%d requests, a HEAD among them): a 404 there marks it gone", n)
	}
	if n := requests.Load(); n == 0 {
		t.Error("the git-only phases did not run: the facade never asked the host for the repository")
	}
	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "not the configured GitLab instance") {
		t.Errorf("no ERROR naming the guard in the log:\n%s", logs.String())
	}
	var platformID int16
	if err := raw.QueryRow(ctx, `SELECT platform_id FROM aveloxis_data.repos WHERE repo_id = $1`, repoID).Scan(&platformID); err != nil {
		t.Fatal(err)
	}
	if platformID != int16(model.PlatformGitLab) {
		t.Errorf("platform_id = %d after the job; the job records, it never rewrites a stored row (SR-7)", platformID)
	}
}

// A redirect in the same job (review round 1 of 0.29.296, B1; the reviewer's
// TestZZRedirectOffInstanceSameJob). A platform-2 repository ON the
// configured instance passes the guard before prelim; prelim then follows a
// redirect to ANOTHER host and rewrites repo_git and the job's repo, the
// platform kept. The guard is asked again of the URL prelim left, and its
// refusal is the one before prelim's: no API phase (the GitLab client is
// never called), the git-only phases, not successful, force_full_collect,
// never gone.
func TestARedirectToAnotherHostInTheSameJobNeverReachesTheGitLabClient(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	if err := db.RunMigrations(ctx, store, logger); err != nil {
		t.Fatalf("RunMigrations: %v", err)
	}
	raw, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(raw.Close)

	const slug = "_avhostguard_redirect"
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer other.Close()
	otherURL := strings.Replace(other.URL, "127.0.0.1", "localhost", 1) // another host
	configured := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			http.Redirect(w, r, otherURL+"/"+slug+"/Moved", http.StatusMovedPermanently)
			return
		}
		http.NotFound(w, r)
	}))
	defer configured.Close()

	deleteTestRepos(t, raw, slug)
	url := configured.URL + "/" + slug + "/Repo"
	var repoID int64
	if err := raw.QueryRow(ctx, `
		INSERT INTO aveloxis_data.repos (repo_group_id, platform_id, repo_git, repo_name, repo_owner)
		VALUES ((SELECT repo_group_id FROM aveloxis_data.repo_groups ORDER BY repo_group_id LIMIT 1), 2, $1, 'Repo', $2)
		RETURNING repo_id`, url, slug).Scan(&repoID); err != nil {
		t.Fatal(err)
	}
	if err := store.EnqueueRepo(ctx, repoID, 0); err != nil {
		t.Fatal(err)
	}
	s := New(store, nil, untouchableGitLab{}, logger, Config{
		Workers: 1,
		GitLab:  &config.PlatformConfig{BaseURL: configured.URL + "/api/v4"},
		Collection: &config.CollectionConfig{
			DaysUntilRecollect: 1,
			RepoCloneDir:       t.TempDir(),
		},
	})
	if err := s.gitLabHostCheck(&model.Repo{Platform: model.PlatformGitLab, GitURL: url}); err != nil {
		t.Fatalf("the premise: the repository starts ON the configured instance, but the guard refuses it: %v", err)
	}
	job, err := store.DequeueNext(ctx, s.workerID, nil)
	if err != nil {
		t.Fatalf("DequeueNext: %v", err)
	}
	for job != nil && job.RepoID != repoID {
		store.CompleteJob(ctx, job.RepoID, false, time.Time{}, time.Hour, 0, 0, 0, 0, 0, 0, 0, 0, "released by host guard redirect test", 1)
		if job, err = store.DequeueNext(ctx, s.workerID, nil); err != nil {
			t.Fatalf("DequeueNext: %v", err)
		}
	}
	if job == nil {
		t.Fatal("could not claim the seeded repo")
	}

	reached := false
	func() {
		defer func() {
			if r := recover(); r != nil {
				reached = true
				t.Logf("the GitLab client was called: %v", r)
			}
		}()
		s.runJob(ctx, job)
	}()
	if reached {
		t.Fatal("the same job called the configured GitLab client for a repository prelim had just moved to another host")
	}
	var git string
	var plat int16
	if err := raw.QueryRow(ctx, `SELECT repo_git, platform_id FROM aveloxis_data.repos WHERE repo_id = $1`, repoID).Scan(&git, &plat); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(git, otherURL) || plat != int16(model.PlatformGitLab) {
		t.Fatalf("the premise: prelim followed the redirect (repo_git %s, platform %d), want %s… and platform 2", git, plat, otherURL)
	}
	var lastError *string
	var forceFull bool
	var status string
	if err := raw.QueryRow(ctx, `SELECT status, last_error, force_full_collect FROM aveloxis_ops.collection_queue WHERE repo_id = $1`,
		repoID).Scan(&status, &lastError, &forceFull); err != nil {
		t.Fatalf("the queue row is gone (marked gone?): %v", err)
	}
	if lastError == nil || !strings.HasPrefix(*lastError, platform.ErrGitLabHostNotConfigured.Error()) {
		t.Errorf("last_error = %v, want the host guard's refusal", lastError)
	} else if !strings.Contains(*lastError, "prelim followed a redirect") || !strings.Contains(*lastError, "the git-only phases ran") {
		t.Errorf("last_error %q does not say what this job did (B5)", *lastError)
	}
	if !forceFull {
		t.Error("force_full_collect is not set")
	}
	if status != "queued" {
		t.Errorf("status = %q, want queued", status)
	}
	if !strings.Contains(logs.String(), "level=ERROR") || !strings.Contains(logs.String(), "not on the configured GitLab instance") {
		t.Errorf("no ERROR naming the guard in the log:\n%s", logs.String())
	}
}

// deleteTestRepos deletes the repositories a test seeded under owner, and
// the rows of their DIRECT children, before the test and again at its
// cleanup (review round 2 of 0.29.296, R2B-5). A job's git-only phases write
// rows the fixture never lists (the scorecard, its history, the SBOM scan,
// the dependencies, the vulnerability scan, the lockfiles), so a
// hand-written child list left the repository behind on every run, a
// foreign key refusing its delete. The children are read from the catalog:
// every table with a single-column foreign key to aveloxis_data.repos, and
// every *_history table of aveloxis_data with a repo_id (they keep no
// foreign key). A grandchild (a table that references a child, not repos:
// email_message_ref, pull_request_analysis, the library_* tables) is NOT
// deleted (review round 3, R3B-4): one with a foreign key to a child makes
// that child's delete, and so this cleanup, fail (the git-only jobs these
// tests run write none today); one without leaves its rows behind. A fixture
// that writes grandchildren deletes them itself. The passes repeat so
// the children can be deleted in any order (one child referencing another,
// both with a repo_id); a deadlock (40P01) is retried. A delete that still
// fails FAILS the test: before it, the fixture's rows were left and only
// said with t.Logf, and a later run of the same test started from them.
func deleteTestRepos(t *testing.T, pool *pgxpool.Pool, owner string) {
	t.Helper()
	run := func() error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute) // test-only bound
		defer cancel()
		rows, err := pool.Query(ctx, `
			SELECT c.conrelid::regclass::text, a.attname
			FROM pg_constraint c
			JOIN pg_attribute a ON a.attrelid = c.conrelid AND a.attnum = c.conkey[1]
			WHERE c.contype = 'f' AND c.confrelid = 'aveloxis_data.repos'::regclass AND cardinality(c.conkey) = 1
			UNION
			SELECT 'aveloxis_data.' || quote_ident(table_name), 'repo_id'
			FROM information_schema.columns
			WHERE table_schema = 'aveloxis_data' AND column_name = 'repo_id' AND table_name LIKE '%\_history'`)
		if err != nil {
			return fmt.Errorf("reading the tables that reference repos: %w", err)
		}
		type ref struct{ table, column string }
		var refs []ref
		for rows.Next() {
			var r ref
			if err := rows.Scan(&r.table, &r.column); err != nil {
				rows.Close()
				return err
			}
			refs = append(refs, r)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		if len(refs) < 40 {
			return fmt.Errorf("found only %d tables that reference repos: the catalog read broke", len(refs))
		}
		var last error
		for pass := 0; pass <= len(refs); pass++ {
			last = nil
			for _, r := range refs {
				if _, err := pool.Exec(ctx, `DELETE FROM `+r.table+` WHERE `+quoteIdent(r.column)+` IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = $1)`, owner); err != nil {
					last = fmt.Errorf("%s: %w", r.table, err)
				}
			}
			if _, err := pool.Exec(ctx, `DELETE FROM aveloxis_data.repos WHERE repo_owner = $1`, owner); err != nil {
				last = fmt.Errorf("aveloxis_data.repos: %w", err)
			}
			if last == nil {
				return nil
			}
		}
		return last
	}
	clean := func() error {
		var err error
		for range 5 {
			var pgErr *pgconn.PgError
			if err = run(); err == nil || !errors.As(err, &pgErr) || pgErr.Code != "40P01" {
				return err
			}
		}
		return err
	}
	if err := clean(); err != nil {
		t.Fatalf("deleting the rows of owner %s before the test: %v", owner, err)
	}
	t.Cleanup(func() {
		if err := clean(); err != nil {
			t.Errorf("cleanup: deleting the rows of owner %s: %v", owner, err)
		}
	})
}

// quoteIdent quotes a column name read from the catalog.
func quoteIdent(name string) string { return pgx.Identifier{name}.Sanitize() }
