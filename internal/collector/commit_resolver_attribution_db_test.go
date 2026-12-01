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
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// fixedSearchClient answers the email searches from a table: an address in
// it is found as (login, number), every other address is no hit.
type fixedSearchClient struct {
	answers map[string]struct {
		login  string
		number int64
	}
}

func (f *fixedSearchClient) SearchUserByEmail(_ context.Context, email string) (string, int64, error) {
	a := f.answers[email]
	return a.login, a.number, nil
}

func (f *fixedSearchClient) SearchCommitByAuthorEmail(context.Context, string) (string, int64, error) {
	return "", 0, nil
}

// attributionFixture is a repository, a resolver over the test database
// whose GitHub commit lookups answer 404 and whose searches answer from a
// table, and the log the resolver writes.
type attributionFixture struct {
	pool     *pgxpool.Pool
	repoID   int64
	resolver *CommitResolver
	search   *fixedSearchClient
	// api answers the GitHub commit lookups: a commit hash in it is
	// answered with that author, every other with 404.
	api map[string]struct {
		login  string
		number int64
	}
	logs *bytes.Buffer
	tag  string
}

func newAttributionFixture(t *testing.T) attributionFixture {
	t.Helper()
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("integration: set AVELOXIS_TEST_DB to run")
	}
	ctx := context.Background()
	pool, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	var logs bytes.Buffer
	lg := slog.New(slog.NewTextHandler(&logs, nil))
	store, err := db.NewPostgresStore(ctx, dsn, lg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	f := attributionFixture{pool: pool, logs: &logs, tag: fmt.Sprintf("_avattr_%d", time.Now().UnixNano()), api: map[string]struct {
		login  string
		number int64
	}{}}
	if err := pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id)
		VALUES ($1, $2, 'r', 1) RETURNING repo_id`, "https://github.com/"+f.tag+"/r", f.tag).Scan(&f.repoID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.commits WHERE repo_id = $1`, f.repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, f.repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.unresolved_commit_emails WHERE email LIKE $1 || '%'`, f.tag)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributors_aliases WHERE alias_email LIKE $1 || '%'`, f.tag)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributor_identities WHERE login LIKE $1 || '%'`, f.tag)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributors WHERE gh_login LIKE $1 || '%' OR cntrb_email LIKE $1 || '%'`, f.tag)
	})
	keys := platform.NewKeyPool([]string{"x"}, lg)
	api := f.api
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		hash := req.URL.Path[strings.LastIndex(req.URL.Path, "/")+1:]
		a, ok := api[hash]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"author": {"login": %q, "id": %d, "type": "User"}, "commit": {"author": {"name": "n", "email": "e"}}}`, a.login, a.number)
	}))
	t.Cleanup(ts.Close)
	f.resolver = NewCommitResolver(store, keys, "", lg)
	f.resolver.http = platform.NewHTTPClient(ts.URL, keys, lg, platform.AuthGitHub)
	f.search = &fixedSearchClient{answers: map[string]struct {
		login  string
		number int64
	}{}}
	f.resolver.searchClient = f.search
	return f
}

// row stores a live or soft-deleted contributor with a GitHub login and an
// address, and returns its id.
func (f attributionFixture) row(t *testing.T, login, email string, deleted int) string {
	t.Helper()
	id := uuid.New().String()
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, gh_login, cntrb_deleted)
		VALUES ($1::uuid, '', $2, $3, $4)`, id, email, login, deleted); err != nil {
		t.Fatal(err)
	}
	return id
}

// commit stores a commit row of the repository by an author address, with
// a platform username already set when one is given.
func (f attributionFixture) commit(t *testing.T, hash, email, username string) {
	t.Helper()
	var user any
	if username != "" {
		user = username
	}
	if _, err := f.pool.Exec(context.Background(), `INSERT INTO aveloxis_data.commits (repo_id, cmt_commit_hash, cmt_filename, cmt_author_raw_email, cmt_author_platform_username)
		VALUES ($1, $2, 'a.go', $3, $4)`, f.repoID, hash, email, user); err != nil {
		t.Fatal(err)
	}
}

func (f attributionFixture) authorOf(t *testing.T, hash string) string {
	t.Helper()
	var id *string
	if err := f.pool.QueryRow(context.Background(), `SELECT cmt_ght_author_id::text FROM aveloxis_data.commits WHERE repo_id = $1 AND cmt_commit_hash = $2`, f.repoID, hash).Scan(&id); err != nil {
		t.Fatal(err)
	}
	if id == nil {
		return ""
	}
	return *id
}

// R17-3. A commit whose address names a contributor row is attributed to
// that row, even when the row's login is also another live row's: the
// resolver found the row by the address, and keeps the row, not only its
// login. Before, it kept the login alone and the login backfill refused a
// login two live rows carry: both commits stayed unattributed. The author's
// later commits (the run's caches) are attributed the same way.
//
// R17-2. What attribution by login leaves is counted, in the run's one
// line: a commit resolved to a login alone whose login names no one row
// gets no alias, and the backfill counts the logins (and their commit rows)
// that are on several live rows, or only on soft-deleted rows.
func TestACommitWhoseAddressNamesARowIsAttributedToThatRow(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	shared := f.tag + "-shared"
	a := f.row(t, shared, f.tag+"-a@example.org", 0)
	b := f.row(t, shared, f.tag+"-b@example.org", 0)
	f.row(t, f.tag+"-gone", f.tag+"-gone@example.org", 1)
	f.commit(t, "a1"+strings.Repeat("0", 38), f.tag+"-a@example.org", "")
	f.commit(t, "a2"+strings.Repeat("0", 38), f.tag+"-a@example.org", "")
	f.commit(t, "b1"+strings.Repeat("0", 38), f.tag+"-b@example.org", "")
	// An address no row holds, which the search finds as the shared login
	// with no number: a login alone, which names two rows.
	f.commit(t, "c1"+strings.Repeat("0", 38), f.tag+"-c@example.org", "")
	f.search.answers[f.tag+"-c@example.org"] = struct {
		login  string
		number int64
	}{shared, 0}
	// A commit the GitHub commit lookup answers for an account whose login
	// is the shared one too: the account's own row is made (the login is
	// held), and the commit is attributed to that row, which only the
	// resolver knows; by its login it names nobody.
	apiNumber := time.Now().UnixNano()%1_000_000_000 + 3_000_000_000
	f.commit(t, "e1"+strings.Repeat("0", 38), f.tag+"-e@example.org", "")
	f.api["e1"+strings.Repeat("0", 38)] = struct {
		login  string
		number int64
	}{shared, apiNumber}
	apiRow, err := db.GitHubUserContributorID(apiNumber)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = f.pool.Exec(c, `DELETE FROM aveloxis_data.contributor_identities WHERE cntrb_id = $1::uuid`, apiRow)
		_, _ = f.pool.Exec(c, `DELETE FROM aveloxis_data.contributors WHERE cntrb_id = $1::uuid`, apiRow)
	})
	// A commit an earlier run gave a login that is only on a soft-deleted row.
	f.commit(t, "d1"+strings.Repeat("0", 38), f.tag+"-d@example.org", f.tag+"-gone")

	if _, err := f.resolver.ResolveCommits(ctx, f.repoID, f.tag, "r"); err != nil {
		t.Fatal(err)
	}
	for hash, want := range map[string]string{"a1": a, "a2": a, "b1": b, "c1": "", "d1": "", "e1": apiRow} {
		if got := f.authorOf(t, hash+strings.Repeat("0", 38)); got != want {
			t.Errorf("commit %s is attributed to %q, want %q", hash, got, want)
		}
	}
	var line string
	for _, l := range strings.Split(f.logs.String(), "\n") {
		if strings.Contains(l, "commit resolution complete") {
			line = l
		}
	}
	for _, want := range []string{
		"aliases_login_names_no_single_row=1",
		"backfill_logins_on_several_rows=1", "backfill_commit_rows_on_several_rows=1", "api=1",
		"backfill_logins_only_on_deleted_rows=1", "backfill_commit_rows_only_on_deleted_rows=1",
	} {
		if !strings.Contains(line, want) {
			t.Errorf("the run's line does not carry %s:\n%s", want, line)
		}
	}
	if n := strings.Count(f.logs.String(), "\n"); n > 10 {
		t.Errorf("the run logged %d lines; the counts belong in its one line, not a line a commit:\n%s", n, f.logs.String())
	}
}

// FindContributorByEmail answers deterministically: one live row that holds
// the address is it; two are none unless an alias of the address names one
// of them; with neither, the alias row decides.
func TestTheAddressLookupAnswersOneRowOrNone(t *testing.T) {
	f := newAttributionFixture(t)
	ctx := context.Background()
	store := f.resolver.store
	one := f.row(t, f.tag+"-one", f.tag+"-one@example.org", 0)
	two1 := f.row(t, f.tag+"-two1", f.tag+"-two@example.org", 0)
	f.row(t, f.tag+"-two2", f.tag+"-two@example.org", 0)
	for call := 0; call < 3; call++ { // the same answer every time
		if got, err := store.FindContributorByEmail(ctx, f.tag+"-one@example.org"); err != nil || got.CntrbID != one {
			t.Errorf("one row holds the address: %+v, %v; want %s", got, err, one)
		}
		if got, err := store.FindContributorByEmail(ctx, f.tag+"-two@example.org"); err != nil || got.CntrbID != "" {
			t.Errorf("two rows hold the address and no alias names one: %+v, %v; want none", got, err)
		}
	}
	if err := store.EnsureContributorAlias(ctx, two1, f.tag+"-two@example.org", "test", "test"); err != nil {
		t.Fatal(err)
	}
	if got, err := store.FindContributorByEmail(ctx, f.tag+"-two@example.org"); err != nil || got.CntrbID != two1 {
		t.Errorf("two rows hold the address and an alias names one: %+v, %v; want %s", got, err, two1)
	}
	if login, err := store.FindLoginByEmail(ctx, f.tag+"-two@example.org"); err != nil || login != f.tag+"-two1" {
		t.Errorf("FindLoginByEmail = (%q, %v), want the login of the row the alias names", login, err)
	}
}
