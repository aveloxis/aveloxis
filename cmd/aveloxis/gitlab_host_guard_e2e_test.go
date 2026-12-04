// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The host guard end to end (SR-10; summary/77 §1 item 1): the JSON value
// gitlab.base_url → `aveloxis add-repo` → the stored platform_id. With the
// GitLab base set to a self-hosted instance, a gitlab.com URL is a generic
// git repository (3) and a URL of the configured instance is GitLab (2);
// with the default (no gitlab block: gitlab.com), the self-hosted URL is the
// generic one. The config is read by the command itself (loadConfig), so a
// layer that drops or clamps the value between the file and the store fails
// here.
func TestAddRepoClassifiesGitLabByTheConfiguredBaseURL(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	restoreOutboundPolicy(t)
	dbc, _ := testDatabaseConfig(t, dsn)
	ctx := context.Background()
	pool, err := db.OpenPool(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	const owner = "_avaddrepo_hostguard"
	clean := func() {
		for _, q := range []string{
			`DELETE FROM aveloxis_ops.collection_queue WHERE repo_id IN (SELECT repo_id FROM aveloxis_data.repos WHERE repo_owner = '` + owner + `')`,
			`DELETE FROM aveloxis_data.repos WHERE repo_owner = '` + owner + `'`,
		} {
			if _, err := pool.Exec(context.Background(), q); err != nil {
				t.Logf("cleanup: %v", err)
			}
		}
	}
	clean()
	t.Cleanup(clean)

	writeConfig := func(gitlabBase *string) string {
		cfg := map[string]any{"database": dbc}
		if gitlabBase != nil {
			cfg["gitlab"] = map[string]any{"base_url": *gitlabBase}
		}
		b, err := json.Marshal(cfg)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "aveloxis.json")
		if err := os.WriteFile(path, b, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	stored := func(url string) int16 {
		t.Helper()
		var p int16
		if err := pool.QueryRow(ctx, `SELECT platform_id FROM aveloxis_data.repos WHERE repo_git = $1`, url).Scan(&p); err != nil {
			t.Fatalf("no repos row for %s: %v", url, err)
		}
		return p
	}
	selfHosted := "https://gitlab.example.invalid/api/v4"
	examined := 0
	for _, c := range []struct {
		what string
		base *string
		url  string
		want model.Platform
	}{
		{"self-hosted configured, gitlab.com", &selfHosted, "https://gitlab.com/" + owner + "/a", model.PlatformGenericGit},
		{"self-hosted configured, its own URL", &selfHosted, "https://gitlab.example.invalid/" + owner + "/b", model.PlatformGitLab},
		{"default, gitlab.com", nil, "https://gitlab.com/" + owner + "/c", model.PlatformGitLab},
		{"default, a self-hosted GitLab", nil, "https://gitlab.example.invalid/" + owner + "/d", model.PlatformGenericGit},
	} {
		if err := runAddRepo(writeConfig(c.base), []string{c.url}, 100); err != nil {
			t.Fatalf("%s: add-repo: %v", c.what, err)
		}
		if got := stored(c.url); got != int16(c.want) {
			t.Errorf("%s: %s stored as platform %d, want %d", c.what, c.url, got, c.want)
		}
		examined++
	}
	srctest.MinCount(t, "adds examined", examined, 4)
}

// Every process that opens a store tells it the configured GitLab instance,
// from the config it loaded, right after opening it: the store's host guard
// (UpsertRepo) reads nothing else. The denominator is EVERY function of the
// command's package that opens a store (db.NewPostgresStore; review round 1
// of 0.29.296, B2): the pin listed seven processes before, found by the
// add paths it knew, and load-numfocus-projects, which adds repositories
// through admin.AddToGroup, was not among them. A function that opens a
// store and never adds or collects a repository is in neverAddsARepository
// with its reason, and may not reach any path this pin knows: neither in its
// own body nor in a function of this package it calls, followed through
// every call (review round 3 of 0.29.296, R3A-2: mark-gone-repos looked its
// redirect targets up in runMarkGoneRepos, which its opener calls).
//
// The paths are the operations that add a repository or start its
// collection, and every store method whose answer depends on the GitLab
// instance the store was told (review round 3, R3A-2: since R2A-1,
// FindRepoByURL resolves a demoted URL's case variant through it, and three
// exempt commands that call it answered differently from serve, the web and
// the API). guardReadingStoreMethods derives the second list from the store's
// own source (every exported method that reaches gitLabHints), and the pin
// fails on one this list lacks.
//
// A function that hands the store it opened out of itself (its signature
// returns a store, or it keeps one in a field) may not be on that list
// (review round 2 of 0.29.296, R2A-2): its callers never call
// db.NewPostgresStore, so they were outside this pin's denominator, and a
// caller of an exempt helper that added a repository escaped it. Such a
// helper tells the store itself; storeHandedOut finds them.
func TestEveryProcessThatAddsRepositoriesTellsTheStoreItsGitLab(t *testing.T) {
	tells := regexp.MustCompile(`\.SetGitLabBaseURL\(\s*cfg\.GitLab\.BaseURL\s*\)`)
	addPaths := []string{".UpsertRepo(", "addOneRepo(", "scheduler.NewWithKeys(", "scheduler.New(", "newWebServer(", "newAPIServer(",
		"admin.New(", "AddReposToGroup(", "AddToGroup(", "AddOrgToGroup(", "EnqueueRepo(", "ClientForRepo(", ".CollectRepo(",
		// The store methods that read the configured instance (R3A-2).
		".FindRepoByURL(", ".ProcessApprovedAddRequest("}
	guardMethods := guardReadingStoreMethods(t)
	for _, m := range guardMethods {
		listed := false
		for _, call := range addPaths {
			if strings.TrimPrefix(call, ".") == m+"(" {
				listed = true
			}
		}
		if !listed {
			t.Errorf("the store method %s reads the GitLab instance the store was told (it reaches gitLabHints), and is not in this pin's paths: add \".%s(\"", m, m)
		}
	}
	// A liveness floor for the derivation (it finds none if gitLabHints is
	// renamed or the parse reads nothing), not today's count (four).
	srctest.MinCount(t, "exported store methods that read the GitLab instance", len(guardMethods), 1)

	files := srctest.PackageFiles(t, "cmd/aveloxis", 30)
	bodies, methods := map[string]string{}, map[string]bool{}
	for _, code := range files {
		stripped := srctest.StripGoComments(code)
		for name, body := range srctest.FuncParts(t, stripped) {
			if name != srctest.PackageLevel {
				bodies[name] += body
			}
		}
		for m := range srctest.MethodNames(t, stripped) {
			methods[m] = true
		}
	}
	sh := readStoreShapes(t, files)
	opened, read, handedOut, followed := 0, 0, 0, 0
	seen := map[string]bool{}
	for file, code := range files {
		handsOut := storeHandedOut(t, file, code, sh)
		for name, body := range srctest.FuncParts(t, srctest.StripGoComments(code)) {
			read++
			open := strings.Index(body, "db.NewPostgresStore(")
			if name == srctest.PackageLevel || open < 0 {
				continue
			}
			opened++
			seen[name] = true
			if handsOut[name] {
				handedOut++
				if _, ok := neverAddsARepository[name]; ok {
					t.Errorf("%s (%s) hands the store it opens to its caller, and is listed in neverAddsARepository: its callers open no store this pin reads, so one that adds a repository would escape. Tell the store the GitLab instance here and take it off the list", name, file)
					continue
				}
			}
			if reason, ok := neverAddsARepository[name]; ok {
				if strings.TrimSpace(reason) == "" {
					t.Errorf("%s (%s) is listed as never adding a repository with no reason", name, file)
				}
				for via, reached := range reachedBodies(name, bodies, methods) {
					followed++
					for _, call := range addPaths {
						if strings.Contains(reached, call) {
							t.Errorf("%s (%s) is listed as never adding or collecting a repository, and calls %s (in %s): tell its store the GitLab instance and take it off the list", name, file, call, via)
						}
					}
				}
				continue
			}
			if at := tells.FindStringIndex(body); at == nil || at[0] < open {
				t.Errorf("%s (%s) opens a store and does not tell it the configured GitLab instance (store.SetGitLabBaseURL(cfg.GitLab.BaseURL)) after opening it; or list it in neverAddsARepository with the reason it never adds or collects a repository", name, file)
			}
		}
	}
	for name := range neverAddsARepository {
		if !seen[name] {
			t.Errorf("neverAddsARepository lists %s, which opens no store in cmd/aveloxis: correct the list", name)
		}
	}
	srctest.MinCount(t, "functions of cmd/aveloxis that open a store examined", opened, 40)
	// A liveness floor for storeHandedOut, not a count of today's helpers
	// (review round 3, R3B-1): it fails only if the detection finds none at
	// all, so removing one helper fails on its own rule, never here.
	srctest.MinCount(t, "functions of cmd/aveloxis that hand the store they open out", handedOut, 1)
	srctest.MinCount(t, "functions of cmd/aveloxis read", read, 200)
	srctest.MinCount(t, "bodies the exempt functions reach, read", followed, len(neverAddsARepository))
}

// callName finds a call: an identifier followed by "(", and the "." before
// it for a method call. It reads no other byte before the name (N2, the
// narrow check of 0.29.300): a pattern that consumed one consumed the "("
// of an outer call, and the inner call of wrap(runX(...)) was never read.
var callName = regexp.MustCompile(`(\.?)\b(\w+)\(`)

// reachedBodies is the body of the function name and of every function of
// the package it reaches by calls, transitively, keyed by the function. A
// call `f(` follows a package function f; a call `.m(` follows a method m
// the package declares (by name: every method of that name, which reads
// more, never less). A call through a function value or an interface of
// another package is not followed.
func reachedBodies(name string, bodies map[string]string, methods map[string]bool) map[string]string {
	out := map[string]string{}
	queue := []string{name}
	for len(queue) > 0 {
		n := queue[0]
		queue = queue[1:]
		body, ok := bodies[n]
		if _, done := out[n]; done || !ok {
			continue
		}
		out[n] = body
		for _, m := range callName.FindAllStringSubmatch(body, -1) {
			callee := m[2]
			if m[1] == "." && !methods[callee] {
				continue
			}
			if _, ok := bodies[callee]; ok {
				queue = append(queue, callee)
			}
		}
	}
	return out
}

// guardReadingStoreMethods is every exported method of internal/db that
// reaches gitLabHints, the configured GitLab instance SetGitLabBaseURL set,
// through calls inside the package (a call `s.f(` or `f(`; by name).
func guardReadingStoreMethods(t *testing.T) []string {
	t.Helper()
	calls := map[string]map[string]bool{}
	for file, code := range srctest.PackageFiles(t, "internal/db", 100) {
		f, err := parser.ParseFile(token.NewFileSet(), file, srctest.StripGoComments(code), 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if calls[fn.Name.Name] == nil {
				calls[fn.Name.Name] = map[string]bool{}
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if c, ok := n.(*ast.CallExpr); ok {
					switch f := c.Fun.(type) {
					case *ast.Ident:
						calls[fn.Name.Name][f.Name] = true
					case *ast.SelectorExpr:
						calls[fn.Name.Name][f.Sel.Name] = true
					}
				}
				return true
			})
		}
	}
	reaches := map[string]bool{"gitLabHints": true}
	for changed := true; changed; {
		changed = false
		for name, callees := range calls {
			if reaches[name] {
				continue
			}
			for c := range callees {
				if reaches[c] {
					reaches[name], changed = true, true
					break
				}
			}
		}
	}
	var out []string
	for name := range reaches {
		if ast.IsExported(name) && name != "SetGitLabBaseURL" {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// neverAddsARepository: the functions of cmd/aveloxis that open a store and
// never add or collect a repository, each with the reason (reviewed; the
// pin above fails on one that calls an add path it knows).
var neverAddsARepository = map[string]string{
	"ackDeployCmd":                     "adds no repository: records an operator's acknowledgement of a deploy step",
	"adoptForgeIDCmd":                  "adds no repository: adopts a forge ID change an operator reviewed, on a stored row; no add",
	"backfillExternalKeysCmd":          "adds no repository: fills package keys of stored dependency rows",
	"backfillIdentitiesCmd":            "adds no repository: fills contributor identities of stored rows",
	"backfillJiraIdentitiesCmd":        "adds no repository: fills Jira identities of stored rows",
	"backfillMailingListProjectionCmd": "adds no repository: projects stored mailing-list messages",
	"distributionStatsCmd":             "adds no repository: prints distribution statistics (read only)",
	"generateShowcaseCmd":              "adds no repository: renders a showcase from stored data (read only)",
	"healCommitDailyCmd":               "adds no repository: rebuilds the daily commit table from stored commits",
	"healLibyearCmd":                   "adds no repository: re-resolves libyear of stored dependency rows",
	"healVulnerabilitiesCmd":           "adds no repository: rescans stored dependencies against OSV.dev",
	"mailingListStatsCmd":              "adds no repository: prints mailing-list statistics (read only)",
	"migrateCmd":                       "adds no repository: schema migration and its ledgered data steps; no step adds a repository",
	"refreshViewsCmd":                  "adds no repository: refreshes materialized views and aggregates",
	"registerJiraProjectsCmd":          "adds no repository: registers Jira projects against stored repositories",
	"resolveEmailIdentitiesCmd":        "adds no repository: resolves stored commit addresses to contributors",
	"rewalkWhitespaceCmd":              "adds no repository: re-walks the git history of stored repositories (git only, no forge API)",
	"runAddKey":                        "adds no repository: stores an API key",
	"runDataVerify":                    "adds no repository: read-only verification of stored data",
	"runDedupRepos":                    "adds no repository: merges stored case-variant duplicates; it adds none",
	"runHealMessages":                  "adds no repository: refetches the messages of stored repositories; it adds none",
	"runImportKeysFromAugur":           "adds no repository: imports API keys from an Augur database",
	"runMergeCntrbCollisions":          "adds no repository: merges contributor rows",
	"runMigrateCntrbIDs":               "adds no repository: moves contributor rows to their derived ids",
	"runRunScorecard":                  "adds no repository: runs OpenSSF Scorecard on stored repositories",
	"runScancodeWorker":                "adds no repository: scans stored clones",
	"sbomCmd":                          "adds no repository: generates an SBOM from stored data",
	"signupEscrowExportCmd":            "adds no repository: exports the sign-up escrow",
	"stagingStatsCmd":                  "adds no repository: prints staging statistics (read only)",
	"stripQuotedHistoryCmd":            "adds no repository: re-cleans stored message bodies",
	"verifyMailingListCmd":             "adds no repository: checks a registered mailing list (read only)",
}

// storeShapes is what storeHandedOut needs to decide whether a type can hold
// the store: the method names *db.PostgresStore declares, and the interface
// types of cmd/aveloxis and of internal/db by name.
type storeShapes struct {
	storeMethods map[string]bool
	local, dbPkg map[string]*ast.InterfaceType
	// pkgVars are the package-level variables of cmd/aveloxis: a store
	// assigned to one outlives the function that opened it (N1).
	pkgVars map[string]bool
}

func readStoreShapes(t *testing.T, cmdFiles map[string]string) storeShapes {
	t.Helper()
	sh := storeShapes{storeMethods: map[string]bool{}, local: map[string]*ast.InterfaceType{}, dbPkg: map[string]*ast.InterfaceType{},
		pkgVars: map[string]bool{}}
	read := func(files map[string]string, into map[string]*ast.InterfaceType, methods bool) {
		for file, code := range files {
			f, err := parser.ParseFile(token.NewFileSet(), file, code, 0)
			if err != nil {
				t.Fatalf("parse %s: %v", file, err)
			}
			for _, d := range f.Decls {
				switch d := d.(type) {
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						if ts, ok := spec.(*ast.TypeSpec); ok {
							if it, ok := ts.Type.(*ast.InterfaceType); ok {
								into[ts.Name.Name] = it
							}
						}
						if vs, ok := spec.(*ast.ValueSpec); ok && !methods && d.Tok == token.VAR {
							for _, n := range vs.Names {
								sh.pkgVars[n.Name] = true
							}
						}
					}
				case *ast.FuncDecl:
					if !methods || d.Recv == nil || len(d.Recv.List) != 1 {
						continue
					}
					if star, ok := d.Recv.List[0].Type.(*ast.StarExpr); ok {
						if id, ok := star.X.(*ast.Ident); ok && id.Name == "PostgresStore" {
							sh.storeMethods[d.Name.Name] = true
						}
					}
				}
			}
		}
	}
	read(cmdFiles, sh.local, false)
	dbFiles := map[string]string{}
	for file, code := range srctest.PackageFiles(t, "internal/db", 100) {
		dbFiles[file] = srctest.StripGoComments(code)
	}
	read(dbFiles, sh.dbPkg, true)
	srctest.MinCount(t, "methods of *db.PostgresStore read", len(sh.storeMethods), 100)
	return sh
}

// holdsStore reports whether a value of type e can be the store: the store's
// own type *db.PostgresStore, the empty interface (any, interface{}), or an
// interface of cmd/aveloxis or internal/db (or a literal one) every method
// of which the store declares, by name. An embedded interface is read as
// satisfied (the rule errs toward "can hold it", which only makes an exempt
// entry fail). An interface of another package is not read: the store is
// not handed out as one (io.Closer needs Close() error, the store's Close
// returns nothing).
func (sh storeShapes) holdsStore(e ast.Expr) bool {
	satisfied := func(it *ast.InterfaceType) bool {
		for _, m := range it.Methods.List {
			for _, n := range m.Names {
				if !sh.storeMethods[n.Name] {
					return false
				}
			}
		}
		return true
	}
	switch x := e.(type) {
	case *ast.StarExpr:
		sel, ok := x.X.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		pkg, ok := sel.X.(*ast.Ident)
		return ok && pkg.Name == "db" && sel.Sel.Name == "PostgresStore"
	case *ast.Ident:
		if x.Name == "any" {
			return true
		}
		it, ok := sh.local[x.Name]
		return ok && satisfied(it)
	case *ast.SelectorExpr:
		pkg, ok := x.X.(*ast.Ident)
		if !ok || pkg.Name != "db" {
			return false
		}
		it, ok := sh.dbPkg[x.Sel.Name]
		return ok && satisfied(it)
	case *ast.InterfaceType:
		return satisfied(x)
	}
	return false
}

// storeHandedOut names the functions of one source file of cmd/aveloxis that
// open a store (a variable assigned from db.NewPostgresStore) and hand it out
// of themselves (review round 3 of 0.29.296, R3B-1: decided by the
// signature, after a bare return of a named result and an alias escaped the
// return-statement reading):
//   - a result of the function (or of a closure in it) has a type that can
//     hold the store (holdsStore);
//   - an assignment puts a store value in a field (x.f = store), in a
//     package-level variable, through a pointer (*p = store) or into a map
//     or slice element (m[k] = store) (N1, the narrow check of 0.29.300);
//   - a return statement carries a store value (a closure returning it, a
//     composite literal holding it); or
//   - a bare return returns a named result that holds a store value (N1),
//     of the function or of a closure in it.
//
// A store value is the variable itself or an alias of it (s := store, var s
// T = store, followed transitively). A use as a method's receiver
// (store.Close()) or a callee's argument is not handing it out. What it does
// not follow: a store passed to a callee that keeps it (the callee's own
// body is read only if it opens a store), and an interface of a package
// other than cmd/aveloxis and internal/db.
func storeHandedOut(t *testing.T, file, code string, sh storeShapes) map[string]bool {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), file, code, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", file, err)
	}
	out := map[string]bool{}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if !ok || fn.Body == nil {
			continue
		}
		stores := map[string]bool{}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			as, ok := n.(*ast.AssignStmt)
			if !ok || len(as.Rhs) != 1 || len(as.Lhs) == 0 {
				return true
			}
			call, ok := as.Rhs[0].(*ast.CallExpr)
			if !ok {
				return true
			}
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "NewPostgresStore" {
				if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == "db" {
					if id, ok := as.Lhs[0].(*ast.Ident); ok && id.Name != "_" {
						stores[id.Name] = true
					}
				}
			}
			return true
		})
		if len(stores) == 0 {
			continue
		}
		// carries: the expression names a store value other than as a
		// method's receiver or a callee's argument.
		carries := func(e ast.Node) bool {
			found := false
			ast.Inspect(e, func(n ast.Node) bool {
				if found {
					return false
				}
				switch x := n.(type) {
				case *ast.SelectorExpr:
					if id, ok := x.X.(*ast.Ident); ok && stores[id.Name] {
						return false // store.Close and the like
					}
				case *ast.FuncLit:
					return false // a closure's own body is read as its own returns below
				case *ast.CallExpr:
					// A callee's argument (return runX(ctx, store)) gives the
					// store to the callee, not to this function's caller.
					return false
				case *ast.Ident:
					if stores[x.Name] {
						found = true
					}
				}
				return true
			})
			return found
		}
		// Aliases, to a fixed point: a variable given a store value.
		for grew := true; grew; {
			grew = false
			alias := func(id *ast.Ident, v ast.Expr) {
				if id.Name != "_" && !stores[id.Name] && carries(v) {
					stores[id.Name], grew = true, true
				}
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.AssignStmt:
					if len(x.Lhs) == len(x.Rhs) {
						for i, l := range x.Lhs {
							if id, ok := l.(*ast.Ident); ok {
								alias(id, x.Rhs[i])
							}
						}
					}
				case *ast.ValueSpec:
					if len(x.Names) == len(x.Values) {
						for i, id := range x.Names {
							alias(id, x.Values[i])
						}
					}
				}
				return true
			})
		}
		// Names this function declares (parameters, results, receiver,
		// := and var, in closures too): an assignment to one is not to a
		// package-level variable. A name both declared here and a package
		// variable is read as the local one.
		locals := map[string]bool{}
		declare := func(fl *ast.FieldList) {
			if fl == nil {
				return
			}
			for _, f := range fl.List {
				for _, n := range f.Names {
					locals[n.Name] = true
				}
			}
		}
		declare(fn.Recv)
		declare(fn.Type.Params)
		declare(fn.Type.Results)
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncLit:
				declare(x.Type.Params)
				declare(x.Type.Results)
			case *ast.AssignStmt:
				if x.Tok == token.DEFINE {
					for _, l := range x.Lhs {
						if id, ok := l.(*ast.Ident); ok {
							locals[id.Name] = true
						}
					}
				}
			case *ast.RangeStmt:
				if x.Tok == token.DEFINE {
					for _, e := range []ast.Expr{x.Key, x.Value} {
						if id, ok := e.(*ast.Ident); ok {
							locals[id.Name] = true
						}
					}
				}
			case *ast.ValueSpec:
				for _, id := range x.Names {
					locals[id.Name] = true
				}
			}
			return true
		})
		// A bare return in body b of a function of type ft (a closure in b
		// is read on its own) hands out a named result holding a store
		// value.
		bareReturnHandsOut := func(ft *ast.FuncType, b *ast.BlockStmt) bool {
			holds := false
			if ft.Results != nil {
				for _, f := range ft.Results.List {
					for _, n := range f.Names {
						holds = holds || stores[n.Name]
					}
				}
			}
			if !holds || b == nil {
				return false
			}
			found := false
			ast.Inspect(b, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.FuncLit:
					return false
				case *ast.ReturnStmt:
					found = found || len(x.Results) == 0
				}
				return !found
			})
			return found
		}
		if bareReturnHandsOut(fn.Type, fn.Body) {
			out[fn.Name.Name] = true
		}
		resultHolds := func(ft *ast.FuncType) bool {
			if ft.Results == nil {
				return false
			}
			for _, r := range ft.Results.List {
				if sh.holdsStore(r.Type) {
					return true
				}
			}
			return false
		}
		if resultHolds(fn.Type) {
			out[fn.Name.Name] = true
		}
		ast.Inspect(fn.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.FuncLit:
				if resultHolds(x.Type) || bareReturnHandsOut(x.Type, x.Body) {
					out[fn.Name.Name] = true
				}
			case *ast.ReturnStmt:
				for _, r := range x.Results {
					if carries(r) {
						out[fn.Name.Name] = true
					}
				}
			case *ast.AssignStmt:
				for i, l := range x.Lhs {
					// Where the value goes: a field, through a pointer, into
					// an element, or a package-level variable.
					outward := false
					switch lv := l.(type) {
					case *ast.SelectorExpr, *ast.StarExpr, *ast.IndexExpr, *ast.IndexListExpr:
						outward = true
					case *ast.Ident:
						outward = x.Tok != token.DEFINE && sh.pkgVars[lv.Name] && !locals[lv.Name]
					}
					if !outward {
						continue
					}
					if len(x.Rhs) == len(x.Lhs) && carries(x.Rhs[i]) || len(x.Rhs) == 1 && carries(x.Rhs[0]) {
						out[fn.Name.Name] = true
					}
				}
			}
			return true
		})
	}
	return out
}
