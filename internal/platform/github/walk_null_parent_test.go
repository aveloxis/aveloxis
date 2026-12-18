// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package github

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// GitHub can answer a child walk's page with a null where the pull request
// or issue, or its connection, should be, beside a per-path error the parser
// tolerates (it logs the error and decodes the rest). Decoded into value
// structs, that null was zero nodes and no next page, so the walk returned
// the pages it had read with a nil error: a prefix read as the set (L19).
// For labels, assignees and reviewers the store then replaced the stored set
// with it, deleting every stored row past the failed page (0.30.3).

// walkCase is one of the ten child walks, driven through its real method
// for item #7 from the cursor "c0".
type walkCase struct {
	name string // the method
	item string // the item field the walk's query selects
	conn string // the connection field under it
	node string // one node of the connection, as the forge sends it
	run  func(c *Client) (int, error)
}

func walkCases() []walkCase {
	ctx := context.Background()
	var origin model.DataOrigin
	const n = 7
	count := func(l int, err error) (int, error) { return l, err }
	return []walkCase{
		{"paginatePRCommits", "pullRequest", "commits",
			`{"commit":{"id":"C1","oid":"a1","message":"m","committedDate":"2026-01-01T00:00:00Z","author":{"email":"e@x","name":"n","date":"2026-01-01T00:00:00Z","user":null}}}`,
			func(c *Client) (int, error) {
				out, err := c.paginatePRCommits(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginatePRFiles", "pullRequest", "files",
			`{"path":"a.go","additions":1,"deletions":0}`,
			func(c *Client) (int, error) {
				out, err := c.paginatePRFiles(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginatePRReviews", "pullRequest", "reviews",
			`{"databaseId":5,"id":"R5","state":"APPROVED","body":"","submittedAt":"2026-01-01T00:00:00Z"}`,
			func(c *Client) (int, error) {
				out, err := c.paginatePRReviews(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginatePRLabels", "pullRequest", "labels",
			`{"id":"L1","name":"bug"}`,
			func(c *Client) (int, error) {
				out, err := c.paginatePRLabels(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginatePRAssignees", "pullRequest", "assignees",
			`{"id":"U1","databaseId":71,"login":"a"}`,
			func(c *Client) (int, error) {
				out, err := c.paginatePRAssignees(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginatePRReviewers", "pullRequest", "reviewRequests",
			`{"requestedReviewer":{"__typename":"User","id":"U1","databaseId":71,"login":"a"}}`,
			func(c *Client) (int, error) {
				out, err := c.paginatePRReviewers(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginatePRComments", "pullRequest", "comments",
			`{"databaseId":9,"id":"IC9","body":"x","createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`,
			func(c *Client) (int, error) {
				out, err := c.paginatePRComments(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginateIssueLabels", "issue", "labels",
			`{"id":"L1","name":"bug"}`,
			func(c *Client) (int, error) {
				out, err := c.paginateIssueLabels(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginateIssueAssignees", "issue", "assignees",
			`{"id":"U1","databaseId":71,"login":"a"}`,
			func(c *Client) (int, error) {
				out, err := c.paginateIssueAssignees(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
		{"paginateIssueComments", "issue", "comments",
			`{"databaseId":9,"id":"IC9","body":"x","createdAt":"2026-01-01T00:00:00Z","updatedAt":"2026-01-01T00:00:00Z"}`,
			func(c *Client) (int, error) {
				out, err := c.paginateIssueComments(ctx, "o", "r", n, "c0", origin)
				return count(len(out), err)
			}},
	}
}

// walkPage is one page of a walk's connection.
func walkPage(item, conn, node string, next bool, cursor string) string {
	return fmt.Sprintf(`{"data":{"repository":{%q:{%q:{"nodes":[%s],"pageInfo":{"hasNextPage":%t,"endCursor":%q}}}}}}`,
		item, conn, node, next, cursor)
}

// TestChildWalksRefuseANullPage: for each of the ten walks, a page with a
// null item or a null connection fails the walk with a transient error and
// returns none of the pages read before it; two ordinary pages still return
// every item. The walk's other error exits (a stalled cursor, a refused
// request) return none of the pages read either: the walks return the
// connection whole or nothing.
func TestChildWalksRefuseANullPage(t *testing.T) {
	for _, wc := range walkCases() {
		internalUnder := fmt.Sprintf(`"errors":[{"type":"INTERNAL","path":["repository",%q,%q],"message":"Something went wrong"}]`, wc.item, wc.conn)
		page1 := walkPage(wc.item, wc.conn, wc.node, true, "c1")
		for _, tc := range []struct {
			name      string
			responses []string
			want      int // items; -1 means the walk must fail
		}{
			{"two ordinary pages", []string{page1, walkPage(wc.item, wc.conn, wc.node, false, "c2")}, 2},
			{"null item after a page, an INTERNAL error under it",
				[]string{page1, fmt.Sprintf(`{"data":{"repository":{%q:null}},%s}`, wc.item, internalUnder)}, -1},
			{"null connection after a page, an INTERNAL error on it",
				[]string{page1, fmt.Sprintf(`{"data":{"repository":{%q:{%q:null}}},%s}`, wc.item, wc.conn, internalUnder)}, -1},
			{"null item on the first page, no error at all",
				[]string{fmt.Sprintf(`{"data":{"repository":{%q:null}}}`, wc.item)}, -1},
			{"a repeated cursor after a page",
				[]string{page1, walkPage(wc.item, wc.conn, wc.node, true, "c1")}, -1},
			{"a refused request after a page",
				[]string{page1, `{"data":null,"errors":[{"type":"FORBIDDEN","message":"Resource not accessible by integration"}]}`}, -1},
		} {
			t.Run(wc.name+"/"+tc.name, func(t *testing.T) {
				var served atomic.Int32
				fixture := graphqlFixture(t, tc.responses)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					served.Add(1)
					fixture.ServeHTTP(w, r)
				}))
				defer srv.Close()

				got, err := wc.run(newTestGraphQLClient(t, srv.URL))
				if int(served.Load()) != len(tc.responses) {
					t.Errorf("%d requests, want %d", served.Load(), len(tc.responses))
				}
				if tc.want >= 0 {
					if err != nil || got != tc.want {
						t.Fatalf("got %d items, err %v; want %d items and no error", got, err, tc.want)
					}
					return
				}
				if err == nil {
					t.Fatalf("got %d items and no error: a null page was read as the end of the walk", got)
				}
				if got != 0 {
					t.Errorf("the walk failed and still returned %d items read before the failed page", got)
				}
				switch {
				case strings.HasPrefix(tc.name, "a repeated cursor"):
					if !errors.Is(err, platform.ErrCursorStalled) {
						t.Errorf("error %v is not ErrCursorStalled", err)
					}
					return
				case strings.HasPrefix(tc.name, "a refused request"):
					if !errors.Is(err, platform.ErrForbidden) {
						t.Errorf("error %v is not the forge's refusal", err)
					}
					return
				}
				if !errors.Is(err, platform.ErrTransient) || platform.ClassifyError(err) != platform.ClassTransient {
					t.Errorf("error %v is not transient (class %v): the PR batch would not subdivide and rescue through REST", err, platform.ClassifyError(err))
				}
				if msg := err.Error(); !strings.Contains(msg, wc.conn) || !strings.Contains(msg, "#7") {
					t.Errorf("error %q does not name the walk (%s) and the item number (#7)", msg, wc.conn)
				}
			})
		}
	}
}

// The table above covers every child walk of the package: a new walk fails
// here until it is added (and so gets the null cases).
func TestEveryChildWalkIsInTheNullPageTable(t *testing.T) {
	code := srctest.StripGoComments(srctest.PackageSource(t, "internal/platform/github", 10))
	var walks []string
	for _, m := range regexp.MustCompile(`func \(c \*Client\) (paginate\w+)\(`).FindAllStringSubmatch(code, -1) {
		if m[1] != "paginateOversizedChildren" { // the dispatcher, not a walk
			walks = append(walks, m[1])
		}
	}
	var table []string
	for _, wc := range walkCases() {
		table = append(table, wc.name)
	}
	slices.Sort(walks)
	slices.Sort(table)
	if !slices.Equal(walks, table) {
		t.Errorf("child walks in the package %v; the null-page table covers %v", walks, table)
	}
}

// prBatchFake answers the PR batch (by the numbers each request asks for),
// the labels walk, and the REST rescue's reads.
type prBatchFake struct {
	labelsNext map[int]bool   // the PR's labels have a second page
	aliasError map[int]string // the PR's alias is null beside this error (%s is the alias)
	restServes bool           // REST answers the rescue; otherwise 422
	gql, rest  atomic.Int32
	labelWalks atomic.Int32
	restPRs    prNumbers
}

// prNumbers records the PR numbers REST was asked for.
type prNumbers struct {
	mu   sync.Mutex
	nums []int
}

func (s *prNumbers) add(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nums = append(s.nums, n)
}

// list returns the distinct numbers: the rescue reads /pulls/N for the pull
// request, its assignees, its branch data and its repositories.
func (s *prNumbers) list() []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := slices.Clone(s.nums)
	slices.Sort(out)
	return slices.Compact(out)
}

const emptyConn = `{"nodes":[],"pageInfo":{"hasNextPage":false,"endCursor":null}}`

func prBatchNode(n int, labels string) string {
	return fmt.Sprintf(`{"databaseId":%d,"id":"PR_%d","number":%d,"title":"t","body":"","state":"OPEN","locked":false,`+
		`"createdAt":"2026-04-01T12:00:00Z","updatedAt":"2026-04-01T12:00:00Z","closedAt":null,"mergedAt":null,"mergeCommit":null,`+
		`"url":"","authorAssociation":"NONE","author":null,"labels":%s,"assignees":%s,"reviewRequests":%s,"reviews":%s,`+
		`"comments":%s,"commits":%s,"files":%s,"headRefName":"f","headRefOid":"h","baseRefName":"main","baseRefOid":"b",`+
		`"headRepository":null,"baseRepository":null}`,
		1000+n, n, n, labels, emptyConn, emptyConn, emptyConn, emptyConn, emptyConn, emptyConn)
}

func (f *prBatchFake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	if r.URL.Path == "/graphql" {
		f.gql.Add(1)
		var req struct {
			Query     string         `json:"query"`
			Variables map[string]any `json:"variables"`
		}
		body, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(body, &req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		switch {
		case strings.Contains(req.Query, "query PRBatch"):
			var aliases, errs []string
			for i := 0; ; i++ {
				v, ok := req.Variables["n"+strconv.Itoa(i)].(float64)
				if !ok {
					break
				}
				n, alias := int(v), "pr"+strconv.Itoa(i)
				if e, lost := f.aliasError[n]; lost {
					aliases = append(aliases, fmt.Sprintf("%q:null", alias))
					if strings.Contains(e, "%s") {
						e = fmt.Sprintf(e, alias)
					}
					errs = append(errs, e)
					continue
				}
				labels := emptyConn
				if f.labelsNext[n] {
					labels = `{"nodes":[{"id":"L1","name":"bug"}],"pageInfo":{"hasNextPage":true,"endCursor":"L1"}}`
				}
				aliases = append(aliases, fmt.Sprintf("%q:%s", alias, prBatchNode(n, labels)))
			}
			out := `{"data":{"repository":{` + strings.Join(aliases, ",") + `}}`
			if len(errs) > 0 {
				out += `,"errors":[` + strings.Join(errs, ",") + `]`
			}
			_, _ = w.Write([]byte(out + `}`))
		case strings.Contains(req.Query, "query PagPRLabels"):
			f.labelWalks.Add(1)
			_, _ = w.Write([]byte(`{"data":{"repository":{"pullRequest":null}},"errors":[{"type":"INTERNAL","path":["repository","pullRequest","labels"],"message":"Something went wrong"}]}`))
		default:
			http.Error(w, "unexpected query", http.StatusBadRequest)
		}
		return
	}

	f.rest.Add(1)
	m := regexp.MustCompile(`^/repos/o/r/(pulls|issues)/(\d+)(/[a-z_]+)?$`).FindStringSubmatch(r.URL.Path)
	if m == nil {
		http.Error(w, "unexpected path "+r.URL.Path, http.StatusNotFound)
		return
	}
	n, _ := strconv.Atoi(m[2])
	if !f.restServes {
		http.Error(w, `{"message":"refused"}`, http.StatusUnprocessableEntity)
		return
	}
	switch m[1] + m[3] {
	case "pulls":
		f.restPRs.add(n)
		_, _ = fmt.Fprintf(w, `{"id":%d,"node_id":"PR_%d","number":%d,"state":"open","title":"t","body":"","assignees":[],`+
			`"created_at":"2026-04-01T12:00:00Z","updated_at":"2026-04-01T12:00:00Z",`+
			`"head":{"ref":"f","sha":"h","label":"o:f","repo":null,"user":null},"base":{"ref":"main","sha":"b","label":"o:main","repo":null,"user":null}}`,
			1000+n, n, n)
	case "issues/labels":
		_, _ = w.Write([]byte(`[{"id":1,"node_id":"L1","name":"bug"},{"id":2,"node_id":"L2","name":"docs"}]`))
	case "pulls/requested_reviewers":
		_, _ = w.Write([]byte(`{"users":[],"teams":[]}`))
	default:
		_, _ = w.Write([]byte(`[]`))
	}
}

func labelNames(pr *StagedPR) []string {
	var out []string
	for _, l := range pr.Labels {
		out = append(out, l.Name)
	}
	slices.Sort(out)
	return out
}

// End to end through FetchPRBatch: PR #7's labels need a second page, and
// the labels walk is answered with a null pull request. The batch must not
// return #7 with page 1's labels as its set. Here REST serves the rescue:
// the batch subdivides, #8 comes from GraphQL, and #7 is rescued through
// REST with its complete label set.
func TestPRBatchNullLabelsPageIsRescuedThroughREST(t *testing.T) {
	fake := &prBatchFake{labelsNext: map[int]bool{7: true}, restServes: true}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	out, err := newTestGraphQLClient(t, srv.URL).FetchPRBatch(context.Background(), "o", "r", []int{7, 8})
	if err != nil {
		t.Fatalf("FetchPRBatch: %v", err)
	}
	if fake.labelWalks.Load() == 0 {
		t.Fatal("the labels walk was never asked: the fixture does not exercise the null page")
	}
	pr7, pr8 := findPRByNumber(out, 7), findPRByNumber(out, 8)
	if pr7 == nil || pr8 == nil {
		t.Fatalf("PRs returned: %d; want #7 and #8", len(out))
	}
	if got := labelNames(pr7); !slices.Equal(got, []string{"bug", "docs"}) {
		t.Errorf("#7 labels %v; want REST's complete set [bug docs], not page 1's prefix", got)
	}
	if got := fake.restPRs.list(); !slices.Equal(got, []int{7}) {
		t.Errorf("REST was asked for PRs %v; want only #7, the one GraphQL could not read", got)
	}
}

// The same with REST refusing the rescue: the batch fails (ErrPRBatch) and
// #7 is not returned at all.
func TestPRBatchNullLabelsPageFailsWhenRESTCannotRescue(t *testing.T) {
	fake := &prBatchFake{labelsNext: map[int]bool{7: true}}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	out, err := newTestGraphQLClient(t, srv.URL).FetchPRBatch(context.Background(), "o", "r", []int{7, 8})
	if err == nil {
		t.Fatalf("FetchPRBatch returned %d PRs and no error; #7's labels were not read in full", len(out))
	}
	if !errors.Is(err, platform.ErrPRBatch) {
		t.Errorf("error %v is not ErrPRBatch", err)
	}
	if pr7 := findPRByNumber(out, 7); pr7 != nil {
		t.Errorf("#7 was returned with labels %v beside the error", labelNames(pr7))
	}
}

// (b) A null alias is a deleted pull request only when the forge said
// NOT_FOUND for it. One nulled by any other error is a pull request the
// batch lost.
func TestPRBatchLostAliasIsNotADeletedPR(t *testing.T) {
	internal := `{"type":"INTERNAL","path":["repository","%s","commits"],"message":"Something went wrong"}`
	t.Run("INTERNAL under the alias, REST refuses", func(t *testing.T) {
		fake := &prBatchFake{aliasError: map[int]string{2: internal}}
		srv := httptest.NewServer(fake)
		defer srv.Close()
		out, err := newTestGraphQLClient(t, srv.URL).FetchPRBatch(context.Background(), "o", "r", []int{1, 2})
		if err == nil {
			t.Fatalf("FetchPRBatch returned %d PRs and no error: #2 was dropped as deleted", len(out))
		}
		if !errors.Is(err, platform.ErrPRBatch) {
			t.Errorf("error %v is not ErrPRBatch", err)
		}
		if !strings.Contains(err.Error(), "#2") || !strings.Contains(err.Error(), "INTERNAL") {
			t.Errorf("error %q does not name the pull request (#2) and the error type", err)
		}
	})
	t.Run("INTERNAL under the alias, REST rescues", func(t *testing.T) {
		fake := &prBatchFake{aliasError: map[int]string{2: internal}, restServes: true}
		srv := httptest.NewServer(fake)
		defer srv.Close()
		out, err := newTestGraphQLClient(t, srv.URL).FetchPRBatch(context.Background(), "o", "r", []int{1, 2})
		if err != nil || findPRByNumber(out, 1) == nil || findPRByNumber(out, 2) == nil {
			t.Fatalf("got %d PRs, err %v; want #1 from GraphQL and #2 rescued through REST", len(out), err)
		}
		if got := fake.restPRs.list(); !slices.Equal(got, []int{2}) {
			t.Errorf("REST was asked for PRs %v; want only #2", got)
		}
	})
	for name, e := range map[string]string{
		"NOT_FOUND on the alias": `{"type":"NOT_FOUND","path":["repository","%s"],"message":"Could not resolve to a PullRequest with the number of 2."}`,
		"no error names it":      `{"type":"NOT_FOUND","path":["repository","pr9"],"message":"another alias"}`,
	} {
		t.Run(name+": a deleted PR, as before", func(t *testing.T) {
			fake := &prBatchFake{aliasError: map[int]string{2: e}, restServes: true}
			srv := httptest.NewServer(fake)
			defer srv.Close()
			out, err := newTestGraphQLClient(t, srv.URL).FetchPRBatch(context.Background(), "o", "r", []int{1, 2})
			if err != nil || len(out) != 1 || out[0].PR.Number != 1 {
				t.Fatalf("got %d PRs, err %v; want #1 alone and no error", len(out), err)
			}
			if g, r := fake.gql.Load(), fake.rest.Load(); g != 1 || r != 0 {
				t.Errorf("%d GraphQL and %d REST requests; want 1 and 0 (no subdivision, no rescue)", g, r)
			}
		})
	}
}

// The judgement on one null alias, case by case.
func TestPRBatchAliasLoss(t *testing.T) {
	pe := func(typ string, path ...any) platform.GraphQLPathError {
		return platform.GraphQLPathError{Type: typ, Message: "m", Path: path}
	}
	for _, tc := range []struct {
		name string
		errs []platform.GraphQLPathError
		lost bool
	}{
		{"no errors", nil, false},
		{"NOT_FOUND on the alias", []platform.GraphQLPathError{pe("NOT_FOUND", "repository", "pr1")}, false},
		{"INTERNAL on the alias", []platform.GraphQLPathError{pe("INTERNAL", "repository", "pr1")}, true},
		{"FORBIDDEN on the alias", []platform.GraphQLPathError{pe("FORBIDDEN", "repository", "pr1")}, false},
		{"FORBIDDEN below the alias", []platform.GraphQLPathError{pe("FORBIDDEN", "repository", "pr1", "commits")}, true},
		{"typeless on the alias", []platform.GraphQLPathError{pe("", "repository", "pr1")}, true},
		{"INTERNAL under the alias", []platform.GraphQLPathError{pe("INTERNAL", "repository", "pr1", "commits")}, true},
		{"INTERNAL under a list index", []platform.GraphQLPathError{pe("INTERNAL", "repository", "pr1", "files", "nodes", float64(3))}, true},
		{"NOT_FOUND under the alias: the PR exists, a child nulled it", []platform.GraphQLPathError{pe("NOT_FOUND", "repository", "pr1", "commits")}, true},
		{"NOT_FOUND on the alias and INTERNAL under it", []platform.GraphQLPathError{pe("NOT_FOUND", "repository", "pr1"), pe("INTERNAL", "repository", "pr1", "files")}, true},
		{"another alias whose name starts with this one", []platform.GraphQLPathError{pe("INTERNAL", "repository", "pr10")}, false},
		{"another alias", []platform.GraphQLPathError{pe("INTERNAL", "repository", "pr0")}, false},
		{"not under repository", []platform.GraphQLPathError{pe("INTERNAL", "other", "pr1")}, false},
		{"a list index where the alias would be", []platform.GraphQLPathError{pe("INTERNAL", "repository", float64(1))}, false},
		{"the repository alone", []platform.GraphQLPathError{pe("INTERNAL", "repository")}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := aliasLoss(tc.errs, "pr1")
			if (got != nil) != tc.lost {
				t.Errorf("aliasLoss = %+v, want lost=%v", got, tc.lost)
			}
		})
	}
}
