// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// repoSearchIndexCheck is the data-verify check of the index the monitor's
// repository search needs.
const repoSearchIndexCheck = "repository search index"

// TestRepoSearchIndexFindingWarnsAndNeverFails: the index serves the
// monitor's search and nothing else, so for this check a database without it
// (or with an INVALID one) is a WARN, never a FAIL: a missing search index
// does not change data-verify's exit status. (An INVALID index of any name is
// a FAIL of the check of INVALID indexes.) The warning names the index, says
// what its absence costs, what to run, and where each cause is explained.
func TestRepoSearchIndexFindingWarnsAndNeverFails(t *testing.T) {
	for _, tc := range []struct {
		state, severity string
		says            []string
	}{
		{"valid", "OK", []string{"idx_repos_owner_name_trgm", "valid"}},
		{"missing", "WARN", []string{"idx_repos_owner_name_trgm is missing"}},
		{"invalid", "WARN", []string{"idx_repos_owner_name_trgm is INVALID"}},
		// A state the probe does not write is not read as "valid".
		{"", "WARN", nil},
		{"something else", "WARN", nil},
	} {
		r := repoSearchIndexFinding(tc.state)
		if r.Check != repoSearchIndexCheck || r.Severity != tc.severity {
			t.Errorf("state %q: %s %q; want %s %q", tc.state, r.Severity, r.Check, tc.severity, repoSearchIndexCheck)
		}
		for _, want := range tc.says {
			if !strings.Contains(r.Detail, want) {
				t.Errorf("state %q: the detail does not say %q: %s", tc.state, want, r.Detail)
			}
		}
		if tc.severity != "WARN" {
			continue
		}
		for _, want := range []string{
			// What it costs, so that the reader can weigh it.
			"reads the whole repos table",
			// What to run: the deploy steps' own migrate, and its output.
			DeployStepsAdvice, "warning",
			// Where each cause is explained.
			"docs/guide/troubleshooting.md", "Search keystrokes freeze the dashboard",
		} {
			if !strings.Contains(r.Detail, want) {
				t.Errorf("state %q: the warning does not say %q: %s", tc.state, want, r.Detail)
			}
		}
	}
}

// TestDataVerifyReportsTheRepoSearchIndex (AVELOXIS_TEST_DB): data-verify
// says whether the monitor's search index is there. The migrate only warns
// when it cannot build it (the pg_trgm extension could not be created, its
// operator class was not found, or the catalog could not be read), stamps the
// schema all the same, and serve then skips the migration at every start: so
// until this check nothing noticed a database left without the index.
//
// On the package's database: the index is there (OK); dropped, it is a WARN
// and never a FAIL; left INVALID by an interrupted build, it is a WARN that
// says so; and a lookup that fails is a failed probe, never "missing".
func TestDataVerifyReportsTheRepoSearchIndex(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	rebuild := func() {
		t.Helper()
		var errs []error
		migrateStage4DedupAndIndexes(context.Background(), store, slog.New(slog.NewTextHandler(io.Discard, nil)), &errs)
		if len(errs) > 0 {
			t.Fatalf("rebuilding the index with the migrate's stage: %v", errs)
		}
	}
	// Whatever happens below, the package's other tests find a valid index.
	t.Cleanup(func() {
		if state, ok := readRepoSearchIndex(t, context.Background(), store.pool); !ok || !state.valid {
			rebuild()
		}
	})

	if r := verifyFinding(ctx, t, store, repoSearchIndexCheck); r.Severity != "OK" {
		t.Fatalf("a migrated database has the index: %+v", r)
	}

	// A lookup that fails says nothing about the index.
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if r := verifyFinding(stopped, t, store, repoSearchIndexCheck); r.Severity != "FAIL" || !strings.Contains(r.Detail, "probe failed") ||
		strings.Contains(r.Detail, "missing") {
		t.Errorf("a failed lookup must be a failed probe, never a missing index: %+v", r)
	}

	// Dropped: a WARN.
	mustExecRetry(ctx, t, store, `DROP INDEX aveloxis_data.`+repoSearchIndex)
	r := verifyFinding(ctx, t, store, repoSearchIndexCheck)
	if r.Severity != "WARN" || !strings.Contains(r.Detail, "idx_repos_owner_name_trgm is missing") {
		t.Errorf("a database without the index: %+v; want a WARN that says it is missing", r)
	}

	// An interrupted build leaves it INVALID: a writer holds the table, the
	// build creates its index and waits for that writer, and the build's
	// statement is cancelled on the server while it waits. The writer is
	// released only after the build has ended, so the build cannot finish
	// first.
	holder, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(context.Background()) }()
	if _, err := holder.Exec(ctx, `INSERT INTO aveloxis_data.repos (platform_id, repo_git, repo_owner, repo_name) VALUES (1, $1, '_avdvsi', 'r')`,
		"https://github.com/_avdvsi/r"+time.Now().Format("150405.000000000")); err != nil {
		t.Fatalf("the writer that holds the table: %v", err)
	}
	schema, err := ginTrgmOpsSchema(ctx, store.pool)
	if err != nil || schema == "" {
		t.Fatalf("ginTrgmOpsSchema = (%q, %v)", schema, err)
	}
	built := make(chan error, 1)
	go func() {
		_, err := store.pool.Exec(ctx, reposTrgmIndexSQL(schema))
		built <- err
	}()
	// builder is the backend that is building the index, 0 while there is
	// none: the progress view names the index once the build has created it.
	builder := func() (pid int) {
		t.Helper()
		err := store.pool.QueryRow(ctx, `
			SELECT COALESCE(MAX(p.pid), 0) FROM pg_stat_progress_create_index p JOIN pg_class i ON i.oid = p.index_relid
			WHERE i.relname = $1 AND p.datid = (SELECT oid FROM pg_database WHERE datname = current_database())`, repoSearchIndex).Scan(&pid)
		if err != nil {
			t.Fatal(err)
		}
		return pid
	}
	var pid int
	for deadline := time.Now().Add(30 * time.Second); pid == 0; pid = builder() {
		select {
		case err := <-built:
			t.Fatalf("the build ended before it could be interrupted, though a writer held the table: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for the concurrent build to create its index")
		}
		time.Sleep(20 * time.Millisecond)
	}
	mustExecRetry(ctx, t, store, `SELECT pg_cancel_backend($1)`, pid)
	if err := <-built; err == nil {
		t.Fatal("the build finished though its statement was cancelled while a writer held the table")
	}
	if err := holder.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if state, ok := readRepoSearchIndex(t, ctx, store.pool); !ok || state.valid {
		t.Fatalf("the interrupted build left the index present=%v valid=%v; want an INVALID index", ok, state.valid)
	}
	if pid := builder(); pid != 0 {
		t.Fatalf("backend %d is still building the index after its statement was cancelled", pid)
	}
	r = verifyFinding(ctx, t, store, repoSearchIndexCheck)
	if r.Severity != "WARN" || !strings.Contains(r.Detail, "idx_repos_owner_name_trgm is INVALID") {
		t.Errorf("a database with an INVALID index: %+v; want a WARN that says it is INVALID", r)
	}

	// The migrate drops the leftover and builds the index: OK again.
	rebuild()
	if r := verifyFinding(ctx, t, store, repoSearchIndexCheck); r.Severity != "OK" {
		t.Errorf("after the migrate rebuilt the index: %+v; want OK", r)
	}
}
