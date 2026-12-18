// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

// Import direction (0.29.339), generalised from
// TestAdminServiceImportsStayNarrow. Two edges of the package graph are
// held, read from the import declarations and selector uses of the
// non-test sources:
//
//   - nothing under internal/platform imports internal/db DIRECTLY (a
//     package in between is not followed; `go list -deps` shows the
//     closure is model and safego only today). The forge and
//     registry clients sit below the store; the two clients that imported
//     it for the version string alone now take their User-Agent from the
//     caller.
//   - internal/api and internal/web use internal/collector only for the
//     SBOM symbols listed in collectorUsesAllowed. The list is shrink-only:
//     a new symbol fails, and so does a listed one that is no longer used.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// collectorUsesAllowed is the shrink-only list of collector symbols the
// HTTP processes may use: the SBOM builders and formatters, until they move
// out of the collector package.
var collectorUsesAllowed = map[string][]string{
	"internal/api": {
		"AdvisoryURLs", "AnnotateCycloneDXWithVulns", "AnnotateSPDXWithVulns",
		"FormatCycloneDX", "FormatSPDX", "GenerateSBOMWithOptions", "SBOMFormat", "SBOMOptions",
	},
	"internal/web": {"FormatCycloneDX", "FormatSPDX", "GenerateSBOM", "SBOMFormat"},
}

// parsedSources parses every non-test Go file under repoRelDir (its
// subdirectories too when deep), keyed by repo-relative path.
func parsedSources(t *testing.T, repoRelDir string, deep bool, mode parser.Mode) map[string]*ast.File {
	t.Helper()
	root := srctest.Root(t)
	fset := token.NewFileSet()
	out := map[string]*ast.File{}
	base := filepath.Join(root, repoRelDir)
	err := filepath.WalkDir(base, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != base && (!deep || d.Name() == "testdata") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, mode)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		out[filepath.ToSlash(rel)] = f
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// importsOf returns the files of the set that import path, with the name
// each binds it to ("" for the package's own name).
func importsOf(files map[string]*ast.File, path string) map[string]string {
	out := map[string]string{}
	for name, f := range files {
		for _, imp := range f.Imports {
			if p, err := strconv.Unquote(imp.Path.Value); err == nil && p == path {
				bound := ""
				if imp.Name != nil {
					bound = imp.Name.Name
				}
				out[name] = bound
			}
		}
	}
	return out
}

func TestPlatformPackagesDoNotImportTheStore(t *testing.T) {
	module := srctest.ModulePath(t)
	files := parsedSources(t, "internal/platform", true, parser.ImportsOnly)
	srctest.MinCount(t, "non-test files under internal/platform", len(files), 40)
	dirs := map[string]bool{}
	for name := range files {
		dirs[filepath.ToSlash(filepath.Dir(name))] = true
	}
	for _, want := range []string{"internal/platform", "internal/platform/github", "internal/platform/gitlab", "internal/platform/depsdev", "internal/platform/ecosystems"} {
		if !dirs[want] {
			t.Errorf("%s was not examined: the walk no longer reaches it", want)
		}
	}
	store := module + "/internal/db"
	for name, f := range files {
		for _, imp := range f.Imports {
			// The store's own subpackages too.
			if p, err := strconv.Unquote(imp.Path.Value); err == nil && p != store && strings.HasPrefix(p, store+"/") {
				t.Errorf("%s imports %s, a package of the store: a forge or registry client sits below it", name, p)
			}
		}
	}
	for name := range importsOf(files, store) {
		t.Errorf("%s imports internal/db: a forge or registry client sits below the store. Pass the value in (the version string reaches the clients as their User-Agent).", name)
	}
}

// collectorUses returns the collector symbols the package's non-test files
// use, and the files that bind the import in a way the scan cannot follow.
func collectorUses(files map[string]*ast.File, collectorPath string) (used map[string]bool, opaque []string) {
	used = map[string]bool{}
	for name, bound := range importsOf(files, collectorPath) {
		switch bound {
		case ".", "_":
			opaque = append(opaque, name+" (import "+bound+")")
			continue
		case "":
			bound = "collector"
		}
		ast.Inspect(files[name], func(n ast.Node) bool {
			sel, ok := n.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			// A local value that shadows the package name would be counted
			// too: that fails loudly, the safe direction.
			if pkg, ok := sel.X.(*ast.Ident); ok && pkg.Name == bound {
				used[sel.Sel.Name] = true
			}
			return true
		})
	}
	sort.Strings(opaque)
	return used, opaque
}

func TestHTTPProcessesUseTheCollectorOnlyForTheSBOM(t *testing.T) {
	collectorPath := srctest.ModulePath(t) + "/internal/collector"
	for dir, allowed := range collectorUsesAllowed {
		files := parsedSources(t, dir, true, 0)
		srctest.MinCount(t, "non-test files under "+dir, len(files), 10)
		used, opaque := collectorUses(files, collectorPath)
		for _, o := range opaque {
			t.Errorf("%s: %s binds the collector package in a way this test cannot read; import it by name", dir, o)
		}
		allow := map[string]bool{}
		for _, a := range allowed {
			allow[a] = true
			if !used[a] {
				t.Errorf("%s no longer uses collector.%s: remove it from collectorUsesAllowed (the list only shrinks)", dir, a)
			}
		}
		for u := range used {
			if !allow[u] {
				t.Errorf("%s uses collector.%s: the HTTP processes use the collector package for the SBOM only. Move the symbol to a package below both, or take it through the store.", dir, u)
			}
		}
	}
}

// The scan reads a renamed import, and reports the two bindings it cannot
// follow: planted sources, so the test above is not satisfied by spelling.
func TestCollectorUseScanSeesARenamedImport(t *testing.T) {
	const path = "example.org/m/internal/collector"
	parse := func(src string) map[string]*ast.File {
		f, err := parser.ParseFile(token.NewFileSet(), "x.go", src, 0)
		if err != nil {
			t.Fatal(err)
		}
		return map[string]*ast.File{"x.go": f}
	}
	used, opaque := collectorUses(parse("package x\nimport c \""+path+"\"\nvar _ = c.NewFacadeCollector\nfunc f() { collector := 1; _ = collector }\n"), path)
	if !used["NewFacadeCollector"] || len(used) != 1 || len(opaque) != 0 {
		t.Errorf("renamed import: used = %v, opaque = %v; want NewFacadeCollector alone", used, opaque)
	}
	used, _ = collectorUses(parse("package x\nimport \""+path+"\"\nvar _ = collector.Scan\ntype t struct{ collector struct{ Local int } }\nfunc (v t) g() int { return v.collector.Local }\n"), path)
	if !used["Scan"] || used["Local"] {
		t.Errorf("plain import: used = %v; want Scan, and not the field of a value named collector", used)
	}
	for _, binding := range []string{".", "_"} {
		if _, opaque := collectorUses(parse("package x\nimport "+binding+" \""+path+"\"\n"), path); len(opaque) != 1 {
			t.Errorf("import %s: opaque = %v; want it reported", binding, opaque)
		}
	}
	if got := importsOf(parse("package x\nimport \"example.org/m/internal/db\"\n"), "example.org/m/internal/db"); len(got) != 1 {
		t.Errorf("importsOf missed a plain import: %v", got)
	}
}
