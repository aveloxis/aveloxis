// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
)

// The fixture of the 0.30.5 commit-resolver tests (the committer fallback
// removed; the hold on addresses GitHub answered "no account" for): a
// repository on the test database, a commit API that answers per commit
// and counts its requests per path, an e-mail search that answers per
// address and counts its calls, and a resolver built anew for every cycle,
// as the scheduler builds one per job.

// holdAnswer is one answer of the fake commit API.
type holdAnswer struct {
	status int
	// body is given the commit's hash, so that an answer can name the commit
	// it is about as GitHub's does.
	body func(sha string) string
}

// answerNoLink: 200, no account linked to the author's address, and a
// committer account (the one the removed fallback took).
func answerNoLink(committerLogin string, committerID int64) holdAnswer {
	return holdAnswer{status: http.StatusOK, body: func(sha string) string {
		return fmt.Sprintf(`{"sha":%q,"author":null,"committer":{"login":%q,"id":%d,"type":"User"},"commit":{"author":{"name":"An Author","email":"a@example.invalid"},"committer":{"name":"A Committer","email":"c@example.invalid"}}}`,
			sha, committerLogin, committerID)
	}}
}

// answerLinked: 200, the author's address is linked to an account; the
// committer is another account.
func answerLinked(login string, id int64, committerLogin string, committerID int64) holdAnswer {
	return holdAnswer{status: http.StatusOK, body: func(sha string) string {
		return fmt.Sprintf(`{"sha":%q,"author":{"login":%q,"id":%d,"type":"User"},"committer":{"login":%q,"id":%d,"type":"User"},"commit":{"author":{"name":"An Author","email":"a@example.invalid"}}}`,
			sha, login, id, committerLogin, committerID)
	}}
}

// answerBody: 200 with the body as given (%s is the commit's hash).
func answerBody(format string) holdAnswer {
	return holdAnswer{status: http.StatusOK, body: func(sha string) string { return strings.ReplaceAll(format, "%s", sha) }}
}

// answerStatus: the status alone (404: the commit is not on the forge).
func answerStatus(status int) holdAnswer { return holdAnswer{status: status} }

// holdAPI is the fake commit API.
type holdAPI struct {
	mu      sync.Mutex
	byHash  map[string]holdAnswer
	deflt   holdAnswer
	perPath map[string]int
	total   int
}

func (a *holdAPI) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	hash := req.URL.Path[strings.LastIndex(req.URL.Path, "/")+1:]
	a.mu.Lock()
	a.perPath[req.URL.Path]++
	a.total++
	ans, ok := a.byHash[hash]
	if !ok {
		ans = a.deflt
	}
	a.mu.Unlock()
	if ans.status != http.StatusOK {
		w.WriteHeader(ans.status)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprint(w, ans.body(hash))
}

// lookups is how many commit lookups were made in all.
func (a *holdAPI) lookups() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.total
}

// lookupsOf is how many lookups asked about the commit.
func (a *holdAPI) lookupsOf(hash string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	n := 0
	for path, c := range a.perPath {
		if strings.HasSuffix(path, "/"+hash) {
			n += c
		}
	}
	return n
}

// set gives the commit its own answer.
func (a *holdAPI) set(hash string, ans holdAnswer) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.byHash[hash] = ans
}

// holdSearchAnswer is what a search says of an address.
type holdSearchAnswer struct {
	login string
	id    int64
	err   error
	// before runs ahead of the answer (a test cancels the run there).
	before func()
}

// holdSearch is the fake e-mail search: the user search and the commit
// search, each answering per address (no entry: no match) and counting its
// calls per address.
type holdSearch struct {
	mu          sync.Mutex
	user        map[string]holdSearchAnswer
	commit      map[string]holdSearchAnswer
	userCalls   map[string]int
	commitCalls map[string]int
}

func newHoldSearch() *holdSearch {
	return &holdSearch{user: map[string]holdSearchAnswer{}, commit: map[string]holdSearchAnswer{},
		userCalls: map[string]int{}, commitCalls: map[string]int{}}
}

func (s *holdSearch) SearchUserByEmail(_ context.Context, email string) (string, int64, error) {
	s.mu.Lock()
	s.userCalls[email]++
	a := s.user[email]
	s.mu.Unlock()
	if a.before != nil {
		a.before()
	}
	return a.login, a.id, a.err
}

func (s *holdSearch) SearchCommitByAuthorEmail(_ context.Context, email string) (string, int64, error) {
	s.mu.Lock()
	s.commitCalls[email]++
	a := s.commit[email]
	s.mu.Unlock()
	if a.before != nil {
		a.before()
	}
	return a.login, a.id, a.err
}

// calls is how many user searches and commit searches asked about the
// address.
func (s *holdSearch) calls(email string) (user, commit int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.userCalls[email], s.commitCalls[email]
}

// totalCalls is every search made, of both kinds.
func (s *holdSearch) totalCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.userCalls {
		n += c
	}
	for _, c := range s.commitCalls {
		n += c
	}
	return n
}

// holdRecord is one call of the resolver's record seam.
type holdRecord struct {
	addr  string
	tried bool
}

// holdFixture is one repository and its fakes.
type holdFixture struct {
	t      *testing.T
	ctx    context.Context
	store  *db.PostgresStore
	pool   *pgxpool.Pool
	tag    string
	repoID int64
	api    *holdAPI
	server *httptest.Server
	search *holdSearch
	logs   *lockedBuffer
	// committer is the account the fake API names as every commit's
	// committer unless a test says otherwise.
	committerLogin string
	committerID    int64
	nextHash       int
	// records is every call the resolvers made of the record seam, in order.
	records []holdRecord
	// tune, when set, is given each cycle's resolver before it runs.
	tune func(r *CommitResolver)
}

func newHoldFixture(t *testing.T) *holdFixture {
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
	f := &holdFixture{t: t, ctx: ctx, pool: pool, logs: &lockedBuffer{}, search: newHoldSearch(),
		tag: fmt.Sprintf("_avhold_%d", time.Now().UnixNano())}
	lg := slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	f.store, err = db.NewPostgresStore(ctx, dsn, lg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(f.store.Close)
	f.committerLogin = f.tag + "_committer"
	f.committerID = 7_000_000_000 + time.Now().UnixNano()%1_000_000_000
	f.api = &holdAPI{byHash: map[string]holdAnswer{}, perPath: map[string]int{}, deflt: answerNoLink(f.committerLogin, f.committerID)}
	f.server = httptest.NewServer(f.api)
	t.Cleanup(f.server.Close)
	if err := pool.QueryRow(ctx, `INSERT INTO aveloxis_data.repos (repo_git, repo_owner, repo_name, platform_id)
		VALUES ($1, $2, 'r', 1) RETURNING repo_id`, "https://github.com/"+f.tag+"/r", f.tag).Scan(&f.repoID); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		c := context.Background()
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.commits WHERE repo_id = $1`, f.repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.repos WHERE repo_id = $1`, f.repoID)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.unresolved_commit_emails WHERE lower(email) LIKE '%' || $1 || '%'`, f.tag)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributors_aliases WHERE lower(alias_email) LIKE '%' || $1 || '%'`, f.tag)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributor_identities WHERE login LIKE $1 || '%'`, f.tag)
		_, _ = pool.Exec(c, `DELETE FROM aveloxis_data.contributors WHERE gh_login LIKE $1 || '%' OR lower(cntrb_email) LIKE '%' || $1 || '%' OR lower(cntrb_canonical) LIKE '%' || $1 || '%'`, f.tag)
	})
	return f
}

// addr is an address of this fixture: the local part, then the fixture's
// own domain. The tag is lower case, so a test varies the case of the local
// part (or of the whole address) itself.
func (f *holdFixture) addr(local string) string {
	return local + "@" + f.tag + ".example.invalid"
}

// commit stores a commit of the repository by the author address and
// returns its hash. Commits resolve in the order they were stored (the
// resolver reads them in hash order).
func (f *holdFixture) commit(email string) string {
	f.t.Helper()
	f.nextHash++
	hash := fmt.Sprintf("%040x", 0x0305_0000+f.nextHash)
	if _, err := f.pool.Exec(f.ctx, `INSERT INTO aveloxis_data.commits (repo_id, cmt_commit_hash, cmt_filename, cmt_author_raw_email, cmt_author_email)
		VALUES ($1, $2, 'a.go', $3, $3)`, f.repoID, hash, email); err != nil {
		f.t.Fatal(err)
	}
	return hash
}

// commits stores n commits by the address.
func (f *holdFixture) commits(email string, n int) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = f.commit(email)
	}
	return out
}

// resolver builds a resolver for one cycle over the fakes.
func (f *holdFixture) resolver() *CommitResolver {
	lg := slog.New(slog.NewJSONHandler(f.logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	keys := platform.NewKeyPool([]string{"x"}, lg)
	r := NewCommitResolver(f.store, keys, "", lg)
	r.http = platform.NewHTTPClient(f.server.URL, keys, lg, platform.AuthGitHub)
	r.searchClient = f.search
	inner := r.recordUnresolved
	r.recordUnresolved = func(ctx context.Context, addr string, tried bool) error {
		f.records = append(f.records, holdRecord{addr, tried})
		return inner(ctx, addr, tried)
	}
	if f.tune != nil {
		f.tune(r)
	}
	return r
}

// cycle runs one collection's commit resolution with a new resolver.
func (f *holdFixture) cycle() (*ResolveResult, error) {
	return f.resolver().ResolveCommits(f.ctx, f.repoID, f.tag, "r")
}

// mustCycle is cycle for a run that must not fail.
func (f *holdFixture) mustCycle() *ResolveResult {
	f.t.Helper()
	res, err := f.cycle()
	if err != nil {
		f.t.Fatalf("ResolveCommits: %v", err)
	}
	return res
}

// holdRow is what the record holds of an address, in any letter case.
type holdRow struct {
	rows   int
	email  string
	stamp  *time.Time
	stamps int
}

// row reads the record of the address.
func (f *holdFixture) row(email string) holdRow {
	f.t.Helper()
	var r holdRow
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*), COALESCE(min(email), ''), max(last_tried_at), count(last_tried_at)
		FROM aveloxis_data.unresolved_commit_emails WHERE lower(email) = lower($1)`, email).Scan(&r.rows, &r.email, &r.stamp, &r.stamps); err != nil {
		f.t.Fatal(err)
	}
	return r
}

// seedRow stores a row of the record for the address; offset moves its
// stamp from the server's now ("" stores no stamp).
func (f *holdFixture) seedRow(email, offset string) {
	f.t.Helper()
	var err error
	if offset == "" {
		_, err = f.pool.Exec(f.ctx, `INSERT INTO aveloxis_data.unresolved_commit_emails (email) VALUES ($1)`, email)
	} else {
		_, err = f.pool.Exec(f.ctx, `INSERT INTO aveloxis_data.unresolved_commit_emails (email, last_tried_at) VALUES ($1, NOW() + $2::interval)`, email, offset)
	}
	if err != nil {
		f.t.Fatal(err)
	}
}

// age moves the stamps of the fixture's addresses back by one interval and
// forward by another, as that much time passing would (back less forward).
func (f *holdFixture) age(back, forward string) {
	f.t.Helper()
	if _, err := f.pool.Exec(f.ctx, `UPDATE aveloxis_data.unresolved_commit_emails SET last_tried_at = last_tried_at - $2::interval + $3::interval
		WHERE lower(email) LIKE '%' || $1 || '%'`, f.tag, back, forward); err != nil {
		f.t.Fatal(err)
	}
}

// holdCredit is who a commit is credited to.
type holdCredit struct {
	login    string
	authorID string
}

// credit reads who the commit is credited to.
func (f *holdFixture) credit(hash string) holdCredit {
	f.t.Helper()
	var c holdCredit
	if err := f.pool.QueryRow(f.ctx, `SELECT COALESCE(max(cmt_author_platform_username), ''), COALESCE(max(cmt_ght_author_id::text), '')
		FROM aveloxis_data.commits WHERE repo_id = $1 AND cmt_commit_hash = $2`, f.repoID, hash).Scan(&c.login, &c.authorID); err != nil {
		f.t.Fatal(err)
	}
	return c
}

// contributorsOf counts the contributor rows that carry the login.
func (f *holdFixture) contributorsOf(login string) int {
	f.t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, `SELECT count(*) FROM aveloxis_data.contributors WHERE gh_login = $1 OR cntrb_login = $1`, login).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// identityWrites counts what names the address as someone's: alias rows,
// and contributor rows that hold it as their e-mail or canonical address,
// in any letter case.
func (f *holdFixture) identityWrites(email string) int {
	f.t.Helper()
	var n int
	if err := f.pool.QueryRow(f.ctx, `SELECT
		(SELECT count(*) FROM aveloxis_data.contributors_aliases WHERE lower(alias_email) = lower($1)) +
		(SELECT count(*) FROM aveloxis_data.contributors WHERE lower(cntrb_email) = lower($1) OR lower(cntrb_canonical) = lower($1))`, email).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// knownContributor stores a live contributor that holds the address as its
// own, with a GitHub login, and returns its id: what the database lookup
// answers with.
func (f *holdFixture) knownContributor(login, email string) string {
	f.t.Helper()
	id := uuid.New().String()
	if _, err := f.pool.Exec(f.ctx, `INSERT INTO aveloxis_data.contributors (cntrb_id, cntrb_login, cntrb_email, gh_login, cntrb_deleted)
		VALUES ($1::uuid, '', $2, $3, 0)`, id, email, login); err != nil {
		f.t.Fatal(err)
	}
	return id
}

// logged returns the records of a level whose message holds the text.
func (f *holdFixture) logged(level, text string) []map[string]any {
	var out []map[string]any
	for _, line := range strings.Split(f.logs.String(), "\n") {
		var m map[string]any
		if line == "" || json.Unmarshal([]byte(line), &m) != nil {
			continue
		}
		msg, _ := m["msg"].(string)
		if m["level"] == level && strings.Contains(msg, text) {
			out = append(out, m)
		}
	}
	return out
}

// recordsOf is the record-seam calls made for the address, in any spelling.
func (f *holdFixture) recordsOf(email string) []holdRecord {
	var out []holdRecord
	for _, r := range f.records {
		if strings.EqualFold(strings.TrimSpace(r.addr), strings.TrimSpace(email)) {
			out = append(out, r)
		}
	}
	return out
}

// accountedFor fails the test unless every commit of the run has exactly one
// outcome and none is counted as lost to key exhaustion.
func (f *holdFixture) accountedFor(res *ResolveResult) {
	f.t.Helper()
	if res.accounted() != res.TotalCommits || res.KeyExhausted != 0 {
		f.t.Errorf("accounted() = %d of %d commits, KeyExhausted = %d; want every commit counted once and none exhausted (%+v)",
			res.accounted(), res.TotalCommits, res.KeyExhausted, *res)
	}
}
