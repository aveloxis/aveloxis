// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"fmt"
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
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// contributorIDCaches is every map in the collector, the db and the
// scheduler packages that the scan below reads as a cache of contributor
// ids, with the check that keeps it against the contributor merge epoch
// (review 25, H2; review 28, F2), or the reason it needs none. A new such
// map fails TestEveryContributorIDCacheIsCheckedAgainstTheMergeEpoch until
// it is listed here.
var contributorIDCaches = map[string]string{
	"internal/collector/commit_resolver.go emailCache":       "check: (r *CommitResolver) syncCaches",
	"internal/collector/commit_resolver.go hashCache":        "check: (r *CommitResolver) syncCaches",
	"internal/collector/mailinglist_processor.go cntrbCache": "check: (p *MailingListProcessor) checkSenderCache",
	"internal/db/contributors.go cache":                      "check: (r *ContributorResolver) SyncMergeEpoch",
	"internal/db/affiliations.go cache":                      "exempt: email domain to affiliation name; no contributor id",
}

// contributorIDCacheName is what makes a map a candidate by its name or
// its key: a cache, or a map keyed or named by a contributor, an author or
// a sender.
var contributorIDCacheName = regexp.MustCompile(`(?i)cache|cntrb|contributor|author|sender`)

// Every per-process map that holds contributor ids is listed with its epoch
// check (or exempt with a reason). The scan reads the collector, db and
// scheduler packages and their sub-packages (review 31, R31-3), every map
// declared outside a function signature: struct fields, variables (with a
// type, or set from make or a literal), := assignments, including those in
// closures, and sync.Map fields. A map is read as holding contributor ids
// when its values are a string, a named string type, a uuid.UUID, a
// [16]byte, a pointer to one, or a struct with a cntrbID or contributorID
// field or any uuid.UUID field; and its name or key names a cache, a
// contributor, an author or a sender (a struct value with an id field
// counts whatever its name). A sync.Map with such a name is flagged for
// registration whatever it holds. Left out by design: maps with neutral
// names (byLogin, idOf), slices of pairs, LRU types behind a non-map
// field, and generic containers: a cache of contributor ids is given a
// cache name in this code base, and this scan is the tripwire for that
// convention, not a type checker. It counts what it read and fails on
// zero, and fails on a listed map it no longer finds.
func TestEveryContributorIDCacheIsCheckedAgainstTheMergeEpoch(t *testing.T) {
	root := srctest.Root(t)
	scanned := 0
	found := map[string]bool{}
	var dirs []string
	for _, top := range []string{"internal/collector", "internal/db", "internal/scheduler"} {
		err := filepath.WalkDir(filepath.Join(root, top), func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if d.IsDir() {
				if d.Name() == "testdata" {
					return filepath.SkipDir
				}
				dirs = append(dirs, path)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	isUUID := func(e ast.Expr) bool {
		sel, ok := e.(*ast.SelectorExpr)
		if !ok {
			return false
		}
		x, ok := sel.X.(*ast.Ident)
		return ok && x.Name == "uuid" && sel.Sel.Name == "UUID"
	}
	for _, dir := range dirs {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil {
			t.Fatal(err)
		}
		fset := token.NewFileSet()
		parsed := map[string]*ast.File{}
		withIDField := map[string]bool{} // struct types with a contributor id field
		namedString := map[string]bool{} // named string types
		for _, f := range files {
			if strings.HasSuffix(f, "_test.go") {
				continue
			}
			af, err := parser.ParseFile(fset, f, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			parsed[f] = af
			ast.Inspect(af, func(n ast.Node) bool {
				ts, ok := n.(*ast.TypeSpec)
				if !ok {
					return true
				}
				if id, ok := ts.Type.(*ast.Ident); ok && id.Name == "string" {
					namedString[ts.Name.Name] = true
				}
				if st, ok := ts.Type.(*ast.StructType); ok {
					for _, fl := range st.Fields.List {
						if isUUID(fl.Type) {
							withIDField[ts.Name.Name] = true
						}
						for _, nm := range fl.Names {
							if strings.EqualFold(nm.Name, "cntrbID") || strings.EqualFold(nm.Name, "contributorID") {
								withIDField[ts.Name.Name] = true
							}
						}
					}
				}
				return true
			})
		}
		for f, af := range parsed {
			rel := strings.TrimPrefix(filepath.ToSlash(f), filepath.ToSlash(root)+"/")
			see := func(bound string, mt *ast.MapType) {
				scanned++
				v := mt.Value
				if st, ok := v.(*ast.StarExpr); ok {
					v = st.X
				}
				structWithID := false
				holdsIDs := isUUID(v)
				switch vv := v.(type) {
				case *ast.Ident:
					holdsIDs = holdsIDs || vv.Name == "string" || namedString[vv.Name]
					structWithID = withIDField[vv.Name]
				case *ast.ArrayType:
					if lit, ok := vv.Len.(*ast.BasicLit); ok && lit.Value == "16" {
						if el, ok := vv.Elt.(*ast.Ident); ok && el.Name == "byte" {
							holdsIDs = true
						}
					}
				}
				key := fmt.Sprint(mt.Key)
				named := contributorIDCacheName.MatchString(bound) || strings.Contains(key, "contributor")
				if (holdsIDs && named) || structWithID {
					found[rel+" "+bound] = true
				}
			}
			isSyncMap := func(e ast.Expr) bool {
				sel, ok := e.(*ast.SelectorExpr)
				if !ok {
					return false
				}
				x, ok := sel.X.(*ast.Ident)
				return ok && x.Name == "sync" && sel.Sel.Name == "Map"
			}
			mapOf := func(e ast.Expr) *ast.MapType {
				switch rv := e.(type) {
				case *ast.CallExpr:
					if id, ok := rv.Fun.(*ast.Ident); ok && id.Name == "make" && len(rv.Args) > 0 {
						m, _ := rv.Args[0].(*ast.MapType)
						return m
					}
				case *ast.CompositeLit:
					m, _ := rv.Type.(*ast.MapType)
					return m
				}
				return nil
			}
			ast.Inspect(af, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.FuncType:
					return false // parameters and results are not caches
				case *ast.Field:
					if m, ok := x.Type.(*ast.MapType); ok {
						for _, nm := range x.Names {
							see(nm.Name, m)
						}
					}
					if isSyncMap(x.Type) {
						for _, nm := range x.Names {
							scanned++
							if contributorIDCacheName.MatchString(nm.Name) {
								found[rel+" "+nm.Name] = true
							}
						}
					}
				case *ast.ValueSpec:
					if m, ok := x.Type.(*ast.MapType); ok {
						for _, nm := range x.Names {
							see(nm.Name, m)
						}
					}
					if x.Type == nil {
						for i, val := range x.Values {
							if m := mapOf(val); m != nil && i < len(x.Names) {
								see(x.Names[i].Name, m)
							}
						}
					}
				case *ast.AssignStmt:
					for i, r := range x.Rhs {
						if m := mapOf(r); m != nil && i < len(x.Lhs) {
							if id, ok := x.Lhs[i].(*ast.Ident); ok {
								see(id.Name, m)
							}
						}
					}
				}
				return true
			})
		}
	}
	if scanned == 0 {
		t.Fatal("the scan read no map: it no longer reads the packages")
	}
	var names []string
	for k := range found {
		names = append(names, k)
	}
	sort.Strings(names)
	for _, k := range names {
		what, ok := contributorIDCaches[k]
		if !ok {
			t.Errorf("%s holds contributor ids and is not listed: give it a check against the merge epoch once per batch, or list it as exempt with the reason", k)
			continue
		}
		if fn, isCheck := strings.CutPrefix(what, "check: "); isCheck {
			dir := filepath.Dir(strings.Fields(k)[0])
			srcFiles, err := filepath.Glob(filepath.Join(root, dir, "*.go"))
			if err != nil {
				t.Fatal(err)
			}
			declared := false
			for _, sf := range srcFiles {
				src, err := os.ReadFile(sf)
				if err != nil {
					t.Fatal(err)
				}
				declared = declared || (!strings.HasSuffix(sf, "_test.go") && strings.Contains(string(src), "func "+fn+"("))
			}
			if !declared {
				t.Errorf("%s names its check %q, which %s does not declare", k, fn, dir)
			}
		}
	}
	for k := range contributorIDCaches {
		if !found[k] {
			t.Errorf("%s is listed and the scan no longer finds it: remove it, or the scan lost it", k)
		}
	}
	t.Logf("%d maps scanned, %d hold contributor ids", scanned, len(found))
}

// Each check is called from its cache's batch loop. The checks themselves
// are pinned at runtime (TestTheResolverCacheDropsARowAMergeSoftDeleted in
// the db package, TestTheCommitResolverDropsACachedRowAMergeSoftDeleted
// and TestTheMailingListSenderCacheIsCheckedEachBatch here).
func TestEveryContributorCacheChecksTheMergeEpochEachBatch(t *testing.T) {
	for sig, want := range map[string]string{
		// The staged processor: inside the per-batch callback, before the
		// batch is processed.
		"func (p *Processor) ProcessRepo(": "processBatchSize, func(rows []db.StagedRow) error {\n\t\t\tp.syncResolver(ctx)",
		// The metadata pass (repo info, clone stats, traffic, releases; a
		// release resolves its author), per batch.
		"func (sc *StagedCollector) CollectRepo(": "processBatchSize, func(rows []db.StagedRow) error {\n\t\t\t// A release resolves its author: the resolver's cache is\n\t\t\t// checked against the merge epoch per batch here too (review 28,\n\t\t\t// F10).\n\t\t\tproc.syncResolver(ctx)",
		// The closed-by sweep: once per chunk.
		"func (s *ClosedBySweep) Run(": "s.resolver.SyncMergeEpoch(ctx)",
		// The commit resolver: every commitEpochCheckEvery commits.
		"func (r *CommitResolver) ResolveCommits(": "if i%commitEpochCheckEvery == 0 {\n\t\t\tr.syncCaches(ctx, result)",
		// The mailing-list drain: at the start of every batch of a list.
		"func (p *MailingListProcessor) DrainList(": "p.checkSenderCache(ctx, rglsID, cntrbCache, &senderEpoch)\n\t\tdone := make([]int64, 0, len(batch))",
	} {
		if body := srctest.PackageFunc(t, "internal/collector", sig); !strings.Contains(body, want) {
			t.Errorf("%s does not check the merge epoch each batch (%q)", sig, want)
		}
	}
}

// The bound past which a moved epoch drops a cache whole is one batch of
// the staged processing (db.MergeEpochRevalidateMax; review 28, F5).
func TestTheRevalidationBoundIsOneBatch(t *testing.T) {
	if db.MergeEpochRevalidateMax != processBatchSize {
		t.Errorf("db.MergeEpochRevalidateMax = %d, processBatchSize = %d: the bound is one batch", db.MergeEpochRevalidateMax, processBatchSize)
	}
}
