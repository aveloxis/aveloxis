// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// 0.29.236 (the data test of 2026-11-26, summary/70 section 5.11): the
// facade stored about 98% of git's parent edges. git log lists a child
// before its parent and the walk writes in batches of 500 commits; a
// parent edge was inserted right after its child's batch, by a statement
// that joins both hashes to the commits table, so an edge whose parent
// arrived in a later batch selected nothing and was skipped without an
// error. Driven end to end with real git over the dumb HTTP protocol and
// the real store: a history longer than two batches, with a merge whose
// second parent is far back.

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
)

func TestFacadeStoresEveryParentEdgeAcrossBatches(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("integration: set AVELOXIS_TEST_DB to run")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	pool := store.Pool()
	const repoGit = "https://github.com/_av_cmtparents/repo"
	cleanup := func() {
		for _, q := range []string{
			`DELETE FROM aveloxis_data.commit_parents WHERE cmt_id IN (SELECT cmt_id FROM aveloxis_data.commits WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git=$1))`,
			`DELETE FROM aveloxis_data.commit_messages WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git=$1)`,
			`DELETE FROM aveloxis_data.commits WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git=$1)`,
			`DELETE FROM aveloxis_data.repo_commit_daily WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_git=$1)`,
			`DELETE FROM aveloxis_data.repos WHERE repo_git=$1`,
		} {
			if _, err := pool.Exec(context.Background(), q, repoGit); err != nil {
				t.Logf("cleanup: %v", err)
			}
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	var repoID int64
	if err := pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id)
		VALUES ($1, '_av_cmtparents', 'repo', 1) RETURNING repo_id`, repoGit).Scan(&repoID); err != nil {
		t.Fatal(err)
	}

	// 1,203 commits on main (three batches), a side branch cut at commit 10
	// and merged at commit 1,100: the merge's second parent sits two batches
	// after the merge in git log's order.
	bare := t.TempDir()
	gitEnv := append(os.Environ(), "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1")
	git := func(stdin io.Reader, args ...string) string {
		t.Helper()
		cmd := exec.Command("git", args...)
		cmd.Env = gitEnv
		cmd.Stdin = stdin
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return string(out)
	}
	git(nil, "init", "-q", "--bare", "-b", "main", bare)
	var stream bytes.Buffer
	const total = 1203
	commit := func(ref string, mark int, from, merge int) {
		msg := fmt.Sprintf("c%d", mark)
		fmt.Fprintf(&stream, "commit %s\nmark :%d\ncommitter a <a@example.invalid> %d +0000\ndata %d\n%s\n",
			ref, mark, 1500000000+mark*60, len(msg), msg)
		if from > 0 {
			fmt.Fprintf(&stream, "from :%d\n", from)
		}
		if merge > 0 {
			fmt.Fprintf(&stream, "merge :%d\n", merge)
		}
		body := fmt.Sprintf("%d", mark)
		fmt.Fprintf(&stream, "M 100644 inline f%d\ndata %d\n%s\n\n", mark%7, len(body), body)
	}
	const sideMark = total + 1
	for i := 1; i <= total; i++ {
		switch i {
		case 11:
			// The side commit is written first so that the merge can name it.
			commit("refs/heads/side", sideMark, 10, 0)
			commit("refs/heads/main", i, i-1, 0)
		case 1100:
			commit("refs/heads/main", i, i-1, sideMark)
		default:
			commit("refs/heads/main", i, i-1, 0)
		}
	}
	git(&stream, "-C", bare, "fast-import", "--quiet")
	git(nil, "-C", bare, "update-server-info")
	srv := httptest.NewServer(http.StripPrefix("/_av_cmtparents/repo.git", http.FileServer(http.Dir(bare))))
	defer srv.Close()

	var want []string
	for _, line := range strings.Split(strings.TrimSpace(git(nil, "-C", bare, "rev-list", "--parents", "main")), "\n") {
		f := strings.Fields(line)
		for _, p := range f[1:] {
			want = append(want, f[0]+" "+p)
		}
	}
	sort.Strings(want)
	if len(want) != total+1 { // total-1 chain edges, the side commit's one, the merge's second
		t.Fatalf("the fixture has %d parent edges; want %d", len(want), total+1)
	}

	stored := func() []string {
		t.Helper()
		rows, err := pool.Query(ctx, `SELECT DISTINCT c.cmt_commit_hash, p.cmt_commit_hash
			FROM aveloxis_data.commit_parents cp
			JOIN aveloxis_data.commits c ON c.cmt_id = cp.cmt_id
			JOIN aveloxis_data.commits p ON p.cmt_id = cp.parent_id
			WHERE c.repo_id = $1`, repoID)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		var got []string
		for rows.Next() {
			var c, p string
			if err := rows.Scan(&c, &p); err != nil {
				t.Fatal(err)
			}
			got = append(got, c+" "+p)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		sort.Strings(got)
		return got
	}
	rowCount := func() int {
		t.Helper()
		var n int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM aveloxis_data.commit_parents cp
			JOIN aveloxis_data.commits c ON c.cmt_id = cp.cmt_id WHERE c.repo_id = $1`, repoID).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	f := NewFacadeCollector(store, slog.New(slog.NewTextHandler(io.Discard, nil)), t.TempDir())
	res, err := f.CollectRepo(ctx, repoID, srv.URL+"/_av_cmtparents/repo.git")
	if err != nil {
		t.Fatalf("first collection: %v", err)
	}
	if len(res.Errors) != 0 {
		t.Fatalf("first collection reported errors: %v", res.Errors)
	}
	got := stored()
	if len(got) != len(want) {
		missing := 0
		have := map[string]bool{}
		for _, e := range got {
			have[e] = true
		}
		for _, e := range want {
			if !have[e] {
				missing++
			}
		}
		t.Fatalf("after ONE collection commit_parents holds %d of git's %d parent edges (%d missing): an edge whose parent was written in a later batch must still be stored",
			len(got), len(want), missing)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("stored edge %d = %q; git has %q", i, got[i], want[i])
		}
	}
	if n := rowCount(); n != len(want) {
		t.Fatalf("commit_parents has %d rows for %d edges: one row per edge", n, len(want))
	}

	// A second walk over the same history writes nothing new.
	if _, err := f.CollectRepo(ctx, repoID, srv.URL+"/_av_cmtparents/repo.git"); err != nil {
		t.Fatalf("second collection: %v", err)
	}
	if n := rowCount(); n != len(want) {
		t.Fatalf("after a second collection commit_parents has %d rows; want %d", n, len(want))
	}
}
