// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

// Class-sweep ratchets (0.29.339). Two rules that were each decided once
// and then missed at sibling sites are held here for every site:
//
//   - A GraphQL answer whose root is null is not an empty result. The one
//     parser enforces it for the roots named in platform's
//     graphqlRequiredRoots; this test reads the response type of EVERY
//     GraphQL request in the forge clients and fails on a root that is
//     neither required nor reviewed below with how its null is handled.
//   - A recovered panic must reach the result. safego.Recover only logs,
//     so a goroutine that hands something back uses safego.RecoverWith;
//     every safego.Recover site is listed below with why nothing is lost.
//
// Both lists only shrink: a new site fails until it is reviewed, and an
// entry whose site is gone fails until it is removed.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// graphQLRootsReviewed: a request whose response has a root outside
// graphqlRequiredRoots, or whose response type this test cannot read. Key:
// file, function and the root ("?" for an unread type).
var graphQLRootsReviewed = map[string]string{
	"internal/platform/gitlab/client.go mrCountsViaGraphQL project":         "the root and each count are pointers; a nil is returned as an error, never as a zero count",
	"internal/platform/github/contributor_activity.go fetchActivityBatch ?": "an aliased batch decoded into a map: a null alias is read as absent, per chunk (v0.29.56). That is the forge's answer for a deleted account; a null from another tolerated per-path error, or an alias that fails to decode, is read as absent too and the login is stamped as checked (PRE-EXISTING, on the worklist; mark-only)",
}

// requiredGraphQLRoots reads platform's graphqlRequiredRoots from source.
func requiredGraphQLRoots(t *testing.T) map[string]bool {
	t.Helper()
	src := srctest.StripGoComments(srctest.PackageSource(t, "internal/platform", 10))
	m := regexp.MustCompile(`var graphqlRequiredRoots = map\[string\]rootRule\{([^}]*)\}`).FindStringSubmatch(src)
	if m == nil {
		t.Fatal("graphqlRequiredRoots was not found in internal/platform: the rule this test reads has moved")
	}
	out := map[string]bool{}
	for _, kv := range regexp.MustCompile(`"(\w+)":\s*\w+`).FindAllStringSubmatch(m[1], -1) {
		out[kv[1]] = true
	}
	if !out["repository"] || !out["user"] {
		t.Fatalf("graphqlRequiredRoots = %v; repository and user are the required roots this test was written against", out)
	}
	return out
}

// graphQLResponseRoots returns, for each GraphQL request in fn, the JSON
// names of its response struct's top-level fields ("?" when the response is
// not a struct declared in the function).
func graphQLResponseRoots(fn *ast.FuncDecl, named map[string]*ast.StructType) (sites [][]string) {
	// A name declared twice in one function is not read at all: the scan
	// cannot tell which declaration a request uses.
	types := map[string]ast.Expr{}
	declared := map[string]int{}
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		if vs, ok := n.(*ast.ValueSpec); ok && vs.Type != nil {
			for _, name := range vs.Names {
				types[name.Name] = vs.Type
				declared[name.Name]++
			}
		}
		return true
	})
	for name, n := range declared {
		if n > 1 {
			delete(types, name)
		}
	}
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || (sel.Sel.Name != "GraphQL" && sel.Sel.Name != "GraphQLAt") || len(call.Args) == 0 {
			return true
		}
		roots := []string{"?"}
		if ref, ok := call.Args[len(call.Args)-1].(*ast.UnaryExpr); ok && ref.Op == token.AND {
			if id, ok := ref.X.(*ast.Ident); ok {
				st, ok := types[id.Name].(*ast.StructType)
				if tn, isName := types[id.Name].(*ast.Ident); isName {
					st, ok = named[tn.Name], named[tn.Name] != nil
				}
				if ok {
					roots = nil
					for _, f := range st.Fields.List {
						if len(f.Names) == 0 { // an embedded field: its roots are not read
							roots = append(roots, "?")
						}
						for _, name := range f.Names {
							// encoding/json's own rules: an unexported field
							// and a tag of exactly "-" are not decoded, so
							// they are no root ("-," is a key named "-").
							if !ast.IsExported(name.Name) {
								continue
							}
							root := strings.ToLower(name.Name[:1]) + name.Name[1:]
							if f.Tag != nil {
								if tag, err := strconv.Unquote(f.Tag.Value); err == nil {
									jt := reflect.StructTag(tag).Get("json")
									if jt == "-" {
										continue
									}
									if j := strings.Split(jt, ",")[0]; j != "" {
										root = j
									}
								}
							}
							roots = append(roots, root)
						}
					}
				}
			}
		}
		if len(roots) == 0 { // an empty struct, or embedded fields only
			roots = []string{"?"}
		}
		sites = append(sites, roots)
		return true
	})
	return sites
}

// requiredRootIsAlone reports whether a response's roots, when they include
// a required root, include nothing else.
func requiredRootIsAlone(roots []string, required map[string]bool) bool {
	for _, r := range roots {
		if required[r] {
			return len(roots) == 1
		}
	}
	return true
}

// packageStructTypes returns the package-level struct types of a parsed
// package, so a response declared as a named type is read too.
func packageStructTypes(files map[string]*ast.File) map[string]*ast.StructType {
	out := map[string]*ast.StructType{}
	for _, f := range files {
		for _, d := range f.Decls {
			gd, ok := d.(*ast.GenDecl)
			if !ok || gd.Tok != token.TYPE {
				continue
			}
			for _, sp := range gd.Specs {
				if ts, ok := sp.(*ast.TypeSpec); ok {
					if st, ok := ts.Type.(*ast.StructType); ok {
						out[ts.Name.Name] = st
					}
				}
			}
		}
	}
	return out
}

func TestEveryGraphQLRootIsRequiredOrReviewed(t *testing.T) {
	required := requiredGraphQLRoots(t)
	seen := map[string]bool{}
	examined := 0
	for _, dir := range []string{"internal/platform/github", "internal/platform/gitlab"} {
		files := parsedSources(t, dir, false, 0)
		named := packageStructTypes(files)
		for file, f := range files {
			for _, d := range f.Decls {
				fn, ok := d.(*ast.FuncDecl)
				if !ok || fn.Body == nil {
					continue
				}
				for _, roots := range graphQLResponseRoots(fn, named) {
					examined++
					// The parser stops at the first required root that
					// answered (unansweredData, 0.30.2), so a second root
					// beside a required one would go unread.
					if !requiredRootIsAlone(roots, required) {
						t.Errorf("%s %s: response roots %v hold a required root beside another; the parser reads no further than a required root that answered, so it must be the response's only root", file, fn.Name.Name, roots)
					}
					for _, root := range roots {
						if required[root] {
							continue
						}
						key := file + " " + fn.Name.Name + " " + root
						seen[key] = true
						if graphQLRootsReviewed[key] == "" {
							t.Errorf("%s: a GraphQL request whose response root %q is not in platform's graphqlRequiredRoots. A null root decodes as an empty result unless something refuses it: make the root required at the parser, or add this site to graphQLRootsReviewed with how its null is handled.", key, root)
						}
					}
				}
			}
		}
	}
	// The scan reads two directories. A GraphQL request anywhere else is
	// outside it, so there must be none.
	for _, dir := range []string{"internal", "cmd"} {
		for file, f := range parsedSources(t, dir, true, 0) {
			switch filepath.ToSlash(filepath.Dir(file)) {
			case "internal/platform/github", "internal/platform/gitlab", // scanned above
				"internal/platform": // the HTTP client that defines the two methods
				continue
			}
			ast.Inspect(f, func(n ast.Node) bool {
				if call, ok := n.(*ast.CallExpr); ok {
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "GraphQL" || sel.Sel.Name == "GraphQLAt") {
						t.Errorf("%s calls %s outside the forge clients: this test reads the forge clients only. Move the request into a client, or widen the scan.", file, sel.Sel.Name)
					}
				}
				return true
			})
		}
	}
	// Package platform itself is exempt above for the one delegation
	// between the two methods; a second call there would be a request the
	// scan does not read.
	inPlatform := 0
	for _, f := range parsedSources(t, "internal/platform", false, 0) {
		ast.Inspect(f, func(n ast.Node) bool {
			if call, ok := n.(*ast.CallExpr); ok {
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "GraphQL" || sel.Sel.Name == "GraphQLAt") {
					inPlatform++
				}
			}
			return true
		})
	}
	if inPlatform != 1 {
		t.Errorf("%d GraphQL/GraphQLAt calls in package platform, the reviewed count is 1 (GraphQL delegating to GraphQLAt): a request sent from there is outside this scan", inPlatform)
	}
	// 19 requests when this was written; fewer means the scan lost its subject.
	srctest.MinCount(t, "GraphQL requests examined", examined, 19)
	for key := range graphQLRootsReviewed {
		if !seen[key] {
			t.Errorf("graphQLRootsReviewed lists %q, which no request matches any more: remove it (the list only shrinks)", key)
		}
	}
}

// The one-root pin's own table: a response that has a required root has no
// other root (stricter than "at most one required root": a `rateLimit`
// beside `repository` also fails, and would need the parser to read past an
// answered root first).
func TestRequiredRootIsAlone(t *testing.T) {
	required := map[string]bool{"repository": true, "user": true}
	for _, tc := range []struct {
		roots []string
		want  bool
	}{
		{[]string{"repository"}, true},
		{[]string{"user"}, true},
		{[]string{"project"}, true},
		{[]string{"u0", "u1"}, true},
		{[]string{"?"}, true},
		{[]string{"rateLimit", "repository"}, false},
		{[]string{"repository", "rateLimit"}, false},
		{[]string{"repository", "user"}, false},
	} {
		if got := requiredRootIsAlone(tc.roots, required); got != tc.want {
			t.Errorf("requiredRootIsAlone(%v) = %v, want %v", tc.roots, got, tc.want)
		}
	}
}

// The scan reads a root from a JSON tag, from a field name, and reports a
// response type it cannot read: planted sources.
func TestGraphQLRootScanReadsTagsNamesAndUnreadTypes(t *testing.T) {
	src := `package x
func a() { var r struct { Repository struct{} ` + "`json:\"repository\"`" + `; Search struct{} }; _ = c.http.GraphQL(ctx, q, nil, &r) }
type named struct { User struct{} ` + "`json:\"user\"`" + ` }
func b() { var r named; _ = c.http.GraphQLAt(ctx, e, q, nil, &r) }
func e() { var r elsewhere; _ = c.http.GraphQL(ctx, q, nil, &r) }
func g() { var r struct{ named }; _ = c.http.GraphQL(ctx, q, nil, &r) }
func i() { var r struct{ named; Repository struct{} }; _ = c.http.GraphQL(ctx, q, nil, &r) }
func h() {
	{ var r struct{ Repository struct{} }; _ = c.http.GraphQL(ctx, q, nil, &r) }
	{ var r struct{ Search struct{} }; _ = c.http.GraphQL(ctx, q, nil, &r) }
}
func d() { m := map[string]any{}; _ = c.http.GraphQL(ctx, q, nil, &m); _ = c.http.Get(ctx, &m) }
func j() { var r struct { Repository struct{}; pathErrors []int; Skipped int ` + "`json:\"-\"`" + `; Dash int ` + "`json:\"-,\"`" + ` }; _ = c.http.GraphQL(ctx, q, nil, &r) }
`
	f, err := parser.ParseFile(token.NewFileSet(), "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string][][]string{}
	named := packageStructTypes(map[string]*ast.File{"x.go": f})
	for _, d := range f.Decls {
		if fn, ok := d.(*ast.FuncDecl); ok {
			got[fn.Name.Name] = graphQLResponseRoots(fn, named)
		}
	}
	want := map[string][][]string{"a": {{"repository", "search"}}, "b": {{"user"}}, "d": {{"?"}}, "e": {{"?"}}, "g": {{"?"}}, "h": {{"?"}, {"?"}}, "i": {{"?", "repository"}}, "j": {{"repository", "-"}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("roots = %v, want %v", got, want)
	}
}

// safegoRecoverReviewed: every safego.Recover site, keyed by file and the
// label it logs, with why a panic there loses no result. safego.Go, which
// recovers the same way, is not in this list (24 sites): most launch a
// named background loop, and two launch pool runners (scancode-runner,
// distribution-runner), whose scans recover their own panics and record
// them as failed scans. The ORDER of the defers at every site of both kinds
// (the recover runs before the release a caller waits on) is held by
// TestSafegoRecoverRunsBeforeTheReleaseACallerWaitsOn.
var safegoRecoverReviewed = map[string]string{
	"internal/api/portal.go home-repos-refresh":                       "a background cache refresh: the stale entry keeps being served",
	"internal/api/repo_page_rewarm.go repository page cache re-warm":  "a background re-warm pass: nothing is handed back",
	"cmd/aveloxis/main.go repository page cache re-warm":              "the re-warm loop outside its passes (the claim of the saved list, the save at a stop): nothing is handed back; it logs before the wait of runAPI on the loop ends",
	"internal/collector/breadth.go breadth-feeder":                    "feeds a channel; it closes the channel in a defer, so the pool ends",
	"internal/collector/breadth.go breadth-fetcher":                   "PRE-EXISTING, on the worklist: the contributor being fetched gets no outcome, so it is neither stamped nor counted and is claimed again; the pool runs one fetcher short for the rest of the tick",
	"internal/collector/breadth.go breadth-fetchers-wait":             "waits and closes a channel",
	"internal/collector/own_names_compare.go own-names-comparison":    "0.30.5: the measure-only comparison of declared package names, called once at the end of an analysis: it returns nothing and nothing reads what it finds, so a panic there loses only that repository's comparison line; the recover is its first statement and it holds no release, and the analysis goes on to its own last line",
	"internal/collector/distribution/worker.go distribution-runner":   "the runner's loop around processJob, which recovers a panic of its own scan (a failed scan recorded, or the claim rolled back) and returns, so the loop takes the next job; this recover is left with a panic in that recover itself, and it logs before the worker counts the runner as ended",
	"internal/collector/scan_withdrawn.go osv-detail-fetch":           "the worker loop around a call that has its own RecoverWith, which records the id",
	"internal/collector/scancode_worker.go scancode-bookkeeping-wait": "waits on bookkeeping goroutines",
	"internal/db/migrate.go migrate-blocker-watch":                    "an observer that logs lock blockers",
	"internal/db/queue_drain.go drain-heartbeat":                      "a heartbeat",
	"internal/scheduler/activity_history.go activity-history-worker":  "the outcome is committed in a defer that defaults to failed, so a panic is counted and stamped",
	"internal/scheduler/long_jobs_watchdog.go long-jobs-watchdog":     "an observer of one job: it writes stall events and goroutine dumps to its own files and hands nothing back; it logs before it closes the channel the job's stop function waits on",
	"internal/scheduler/scheduler.go background-pools-wait":           "waits on the background pools at shutdown",
	"internal/scheduler/scheduler.go ?":                               "goTracked, the launcher of the tracked background pools (the label is the caller's): it logs before the goroutine leaves the set the shutdown arm waits on. What a panic leaves behind was read for three of its launches only; the others are NOT reviewed for it (the leftover staging drain: a panic in one repository ends the loop and the rest of the drain set stays parked until stale-lock recovery)",
	"internal/scheduler/scheduler.go job-heartbeat":                   "a heartbeat",
}

// safegoRecoverSites returns "file label" for each safego.Recover call of a
// parsed file ("?" when the label is not a string literal).
func safegoRecoverSites(file string, f *ast.File) (sites []string) {
	// The name the file binds the safego package to (a renamed import is
	// read; a dot import is reported as a site of its own).
	bound := ""
	for _, imp := range f.Imports {
		if p, err := strconv.Unquote(imp.Path.Value); err == nil && strings.HasSuffix(p, "/internal/safego") {
			bound = "safego"
			if imp.Name != nil {
				bound = imp.Name.Name
			}
		}
	}
	if bound == "." {
		return []string{file + " (dot import of safego)"}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "Recover" {
			return true
		}
		if pkg, ok := sel.X.(*ast.Ident); !ok || bound == "" || pkg.Name != bound {
			return true
		}
		label := "?"
		if len(call.Args) == 2 {
			if lit, ok := call.Args[1].(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if s, err := strconv.Unquote(lit.Value); err == nil {
					label = s
				}
			}
		}
		sites = append(sites, file+" "+label)
		return true
	})
	return sites
}

func TestEverySafegoRecoverSiteIsReviewed(t *testing.T) {
	seen := map[string]int{}
	files := 0
	for _, dir := range []string{"internal", "cmd"} {
		for file, f := range parsedSources(t, dir, true, 0) {
			files++
			if strings.HasPrefix(file, "internal/safego/") {
				continue
			}
			for _, site := range safegoRecoverSites(file, f) {
				seen[site]++
			}
		}
	}
	srctest.MinCount(t, "non-test files scanned for safego.Recover", files, 300)
	var keys []string
	for k := range seen {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, site := range keys {
		if seen[site] > 1 {
			t.Errorf("%s: %d safego.Recover calls share this file and label; give each its own label so each is reviewed", site, seen[site])
		}
		if safegoRecoverReviewed[site] == "" {
			t.Errorf("%s: a new safego.Recover. It only logs a panic: a goroutine whose result is merged, counted or stamped must use safego.RecoverWith and record the loss. If nothing is handed back, add the site to safegoRecoverReviewed with the reason.", site)
		}
	}
	for site := range safegoRecoverReviewed {
		if seen[site] == 0 {
			t.Errorf("safegoRecoverReviewed lists %q, which is gone: remove it (the list only shrinks)", site)
		}
	}
}

func TestSafegoRecoverScanSeesOnlyThePlainRecover(t *testing.T) {
	src := `package x
import "example.org/m/internal/safego"
func a() {
	defer safego.Recover(l, "one")
	defer safego.RecoverWith(l, "two", func(any) {})
	defer safego.Recover(l, name)
	defer other.Recover(l, "three")
}
`
	f, err := parser.ParseFile(token.NewFileSet(), "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := safegoRecoverSites("x.go", f), []string{"x.go one", "x.go ?"}; !reflect.DeepEqual(got, want) {
		t.Errorf("sites = %v, want %v", got, want)
	}
	for src, want := range map[string][]string{
		"package x\nimport sg \"example.org/m/internal/safego\"\nfunc a() { defer sg.Recover(l, \"renamed\"); defer safego.Recover(l, \"not the package\") }\n": {"x.go renamed"},
		"package x\nimport . \"example.org/m/internal/safego\"\nfunc a() { defer Recover(l, \"dot\") }\n":                                                       {"x.go (dot import of safego)"},
		"package x\nfunc a() { defer safego.Recover(l, \"no import\") }\n":                                                                                      nil,
	} {
		f, err := parser.ParseFile(token.NewFileSet(), "x.go", src, 0)
		if err != nil {
			t.Fatal(err)
		}
		if got := safegoRecoverSites("x.go", f); !reflect.DeepEqual(got, want) {
			t.Errorf("sites = %v, want %v for:\n%s", got, want, src)
		}
	}
}
