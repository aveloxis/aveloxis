// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The comment-strip ratchet (summary/70 5.11, Copilot on PR #263 three
// times, review rounds 15 and 17): a source pin that reads Go source (a
// function body, a type, a package, a whole .go file) and matches text in
// it must take the comments out first (srctest.StripGoComments), or a
// commented-out copy of the code it looks for satisfies it. Chunk 1 stripped
// the sites in the files it touched; this keeps the rest from growing.
//
// A read site is a call that yields Go source text in a test file:
// srctest.FuncBody, PackageFunc, PackageFuncAt, TypeBody, ConstBody,
// PackageSource and PackageFiles; and srctest.Read, os.ReadFile and the
// three local readers (readSourceFile, mustReadFileStr, readSource) when
// the path they are given is a literal .go file (directly or as the last
// segment of a filepath.Join). A site is stripped when its text reaches
// srctest.StripGoComments in the same function: the call is inside
// StripGoComments' arguments; or its value is held in a name that is used
// inside them, or handed to a read site (a FuncBody over a Read) that is
// stripped, or ranged over with a stripped value, or copied to a name that
// is. A pin that reads the comments on purpose carries a comment holding
// commentsKeptMarker on the call's line or the line above, with its reason.
//
// The baseline holds, per test function, how many of its sites are not
// stripped today ("<test file> <function> <count>"). It only shrinks: a
// function above its count fails, and one below it (or gone) must have
// its line lowered or removed. Sites that parse the source with go/parser
// instead of matching text are in it too (they need no stripping): a new
// one carries the marker, which says so.
const commentsKeptMarker = "comments-kept:"

// readerFuncs are the srctest functions whose result is Go source.
var readerFuncs = map[string]bool{
	"FuncBody": true, "PackageFunc": true, "PackageFuncAt": true, "TypeBody": true,
	"ConstBody": true, "PackageSource": true, "PackageFiles": true,
}

// fileReaders read a file by path: a site only when the path is a literal
// .go file. The key is the qualifier ("" for a local helper) and the name.
var fileReaders = map[[2]string]bool{
	{"srctest", "Read"}: true, {"os", "ReadFile"}: true,
	{"", "readSourceFile"}: true, {"", "mustReadFileStr"}: true, {"", "readSource"}: true,
}

// literalGoPath reports whether e is a string literal naming a .go file, or
// a filepath.Join / path.Join whose last argument is one.
func literalGoPath(e ast.Expr) bool {
	if call, ok := e.(*ast.CallExpr); ok {
		if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Join" && len(call.Args) > 0 {
			return literalGoPath(call.Args[len(call.Args)-1])
		}
		return false
	}
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return false
	}
	s, err := strconv.Unquote(lit.Value)
	return err == nil && strings.HasSuffix(s, ".go") && !strings.ContainsAny(s, " \n")
}

// importNames maps a file's import names to the import path's last
// element as the ratchet names packages ("srctest", "strings", "os", ...):
// an alias import (st "…/internal/srctest") is read as the package it
// names (review round 1 of 0.29.297, C2).
func importNames(f *ast.File) map[string]string {
	out := map[string]string{}
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		base := path[strings.LastIndexByte(path, '/')+1:]
		name := base
		if imp.Name != nil {
			name = imp.Name.Name
		}
		out[name] = base
	}
	return out
}

// callName is a call's package (resolved through the file's imports) and
// name ("srctest", "FuncBody"), "" and the name for an unqualified call,
// and "." and the method name for a call on a value (re.MatchString).
func callName(call *ast.CallExpr, imports map[string]string) (string, string) {
	switch f := call.Fun.(type) {
	case *ast.SelectorExpr:
		if x, ok := f.X.(*ast.Ident); ok && x.Obj == nil {
			if pkg, ok := imports[x.Name]; ok {
				return pkg, f.Sel.Name
			}
			return x.Name, f.Sel.Name // a file parsed without its imports (the arms)
		}
		return ".", f.Sel.Name
	case *ast.Ident:
		return "", f.Name
	}
	return "", ""
}

// isReadSite reports whether call yields Go source text.
func isReadSite(call *ast.CallExpr, imports map[string]string) bool {
	q, n := callName(call, imports)
	if q == "srctest" && readerFuncs[n] {
		return true
	}
	if fileReaders[[2]string{q, n}] {
		for _, a := range call.Args {
			if literalGoPath(a) {
				return true
			}
		}
	}
	return false
}

// readsSourceArg: the srctest readers that cut a part out of a source text
// they are handed (their second argument) rather than reading a file.
var readsSourceArg = map[string]bool{"FuncBody": true, "TypeBody": true, "ConstBody": true}

// matchers are the calls that match text: the strings and bytes searches,
// srctest's needle helper, and any call of a method named Match* or Find*
// (a *regexp.Regexp's, and regexp.MatchString).
var matcherFuncs = map[string]bool{
	"Contains": true, "ContainsAny": true, "ContainsRune": true, "ContainsFunc": true, "Count": true,
	"HasPrefix": true, "HasSuffix": true, "Index": true, "IndexAny": true, "IndexByte": true, "IndexRune": true,
	"IndexFunc": true, "LastIndex": true, "LastIndexAny": true, "LastIndexByte": true, "EqualFold": true,
	"Split": true, "SplitN": true, "SplitAfter": true, "Fields": true, "FieldsFunc": true,
	"Cut": true, "CutPrefix": true, "CutSuffix": true,
}

// searchedArgs is the arguments of a matcher call whose text it searches
// (review round 2 of 0.29.297, R2B-3): strings.Contains(s, needle) reads s,
// HasPrefix(s, p) s, Index(s, needle) s, a regexp's MatchString(s) or
// FindString(s) s, regexp.MatchString(pattern, s) s; EqualFold compares
// both. The needle, the prefix and the pattern are not the text a pin
// matches in, so a raw value there is no raw match. A Match*/Find* function
// of another package reads all of its arguments (no rule to tell).
func searchedArgs(call *ast.CallExpr, imports map[string]string) []ast.Expr {
	q, n := callName(call, imports)
	switch {
	case len(call.Args) == 0:
		return nil
	case (q == "strings" || q == "bytes") && n == "EqualFold":
		return call.Args
	case q == "strings" || q == "bytes" || q == "srctest" || q == ".":
		return call.Args[:1]
	case (q == "regexp" || q == "filepath" || q == "path") && strings.HasPrefix(n, "Match") && len(call.Args) > 1:
		return call.Args[1:2]
	}
	return call.Args
}

// iterFuncs are the strings and bytes functions that return an iterator of
// pieces of their text: a range over one with a key alone binds the piece
// to the key (R2B-1).
var iterFuncs = map[string]bool{"Lines": true, "SplitSeq": true, "SplitAfterSeq": true, "FieldsSeq": true, "FieldsFuncSeq": true}

func isMatcher(call *ast.CallExpr, imports map[string]string) bool {
	q, n := callName(call, imports)
	switch {
	case (q == "strings" || q == "bytes") && matcherFuncs[n]:
		return true
	case q == "srctest" && n == "ContainsNormalized":
		return true
	case strings.HasPrefix(n, "Match") || strings.HasPrefix(n, "Find"):
		return q != "" && q != "srctest"
	}
	return false
}

func isStrip(call *ast.CallExpr, imports map[string]string) bool {
	q, name := callName(call, imports)
	return q == "srctest" && name == "StripGoComments"
}

// unstrippedReads returns, per function of a test file's source, the read
// sites that are not stripped and do not carry the marker, and how many
// read sites the file has in all (the denominator).
func unstrippedReads(fset *token.FileSet, f *ast.File) (byFunc map[string]int, examined int) {
	byFunc = map[string]int{}
	imports := importNames(f)
	// The lines that carry the marker.
	marked := map[int]bool{}
	for _, cg := range f.Comments {
		for _, c := range cg.List {
			if strings.Contains(c.Text, commentsKeptMarker) {
				marked[fset.Position(c.End()).Line] = true
			}
		}
	}
	for _, decl := range f.Decls {
		fd, ok := decl.(*ast.FuncDecl)
		if !ok || fd.Body == nil {
			continue
		}
		name := fd.Name.Name
		if fd.Recv != nil && len(fd.Recv.List) > 0 {
			name = fmt.Sprintf("%s.%s", recvName(fd.Recv.List[0].Type), name)
		}
		a := analyseStrips(fd, imports)
		for _, site := range a.sites {
			examined++
			line := fset.Position(site.Pos()).Line
			if marked[line] || marked[line-1] || a.stripped(site) {
				continue
			}
			byFunc[name]++
		}
	}
	return byFunc, examined
}

func recvName(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.StarExpr:
		return recvName(t.X)
	case *ast.Ident:
		return t.Name
	case *ast.IndexExpr:
		return recvName(t.X)
	}
	return "?"
}

// The value analysis (review round 1 of 0.29.297, C2). A site is stripped
// when its text reaches StripGoComments AND no matcher reads its text raw.
// The function's statements are walked in source order; each value carries
// the read sites whose RAW text it holds (raw) and whether it holds text that
// went through StripGoComments (clean). Values are held per variable OBJECT,
// not per name, so a shadowed name is another variable; an assignment
// replaces what its variable holds, so `src = srctest.StripGoComments(src)`
// makes the later matches clean. A value flows through assignments, ranges,
// conversions, concatenation, indexing and any call's arguments (its result
// holds what they held); a matcher (matcherFuncs, ContainsNormalized, a
// Match*/Find* method) that reads a raw value makes every site that value
// holds an offender; srctest.FuncBody, TypeBody and ConstBody over a clean
// text give a clean text, and are stripped sites themselves.
//
// What it still cannot see: a path held in a variable (a read site's path
// must be a literal .go file, so `srctest.Read(t, p)` is no site); a local
// wrapper (a helper that reads, matches or strips for its caller: the
// caller's use of its result is not followed into it, and its own read is
// a site of the helper that is unstripped unless the helper strips it);
// a value returned, stored in a struct field read elsewhere, or sent on a
// channel; and control flow (a reassignment inside one branch counts as if
// it dominated what follows).
//
// Review round 2 of 0.29.297 added: a range with a key alone over an
// iterator of the text (strings.Lines, SplitSeq and their kin, directly or
// held in a name) binds the piece to the key, which holds the text's taint
// (a map's or a slice's key, a name or an index, holds none); a strip whose
// result is thrown away (`_ = srctest.StripGoComments(src)`, or a bare call
// statement) strips nothing; and only a matcher's searched-in argument
// (searchedArgs) reads its text, so a needle drawn from a value that holds
// raw text (a test case's field) is no raw match.
//
// Shapes it still cannot see: a closure that captures the text and reads it
// before the strip (the closure's body is walked where it is written); a
// map value assigned by index (m[k] = src is read, not bound); a matcher
// held in a variable (f := strings.Contains; f(src, "x")) or a method value
// (re.MatchString passed along); SplitSeq or Lines whose pieces are then
// compared with == (a comparison is no matcher); a key-only range over a
// channel or an iterator of another kind; a path in a variable; a wrapper;
// a struct field read in another function; and a value sent on a channel.
// Review round 3 of 0.29.297 (R3B-2) added three more it does not see: a
// closure's parameter bound by a higher-order call (slices.ContainsFunc(
// lines, func(l string) bool { ... }): l holds nothing, since a call's
// arguments flow only into its result); text written into a
// strings.Builder (b.WriteString(src) binds nothing to b, so b.String()
// holds nothing); and a struct field written in the same function
// (tc.text = src evaluates the field as an operand and binds nothing, so a
// later match of tc.text reads only what tc held).
type stripAnalysis struct {
	imports map[string]string
	sites   []*ast.CallExpr
	env     map[any]valueInfo // by *ast.Object, or by name for an unresolved identifier
	reached map[*ast.CallExpr]bool
	rawUse  map[*ast.CallExpr]bool
	// discarded: the strip calls whose result is thrown away (R2B-2).
	discarded map[*ast.CallExpr]bool
}

type valueInfo struct {
	raw   map[*ast.CallExpr]bool
	clean bool
	// seq: the value is an iterator of pieces of its text (iterFuncs); not
	// carried through union, only through a binding.
	seq bool
}

func union(vs ...valueInfo) valueInfo {
	out := valueInfo{}
	for _, v := range vs {
		for s := range v.raw {
			if out.raw == nil {
				out.raw = map[*ast.CallExpr]bool{}
			}
			out.raw[s] = true
		}
		out.clean = out.clean || v.clean
	}
	return out
}

func analyseStrips(fd *ast.FuncDecl, imports map[string]string) *stripAnalysis {
	a := &stripAnalysis{imports: imports, env: map[any]valueInfo{},
		reached: map[*ast.CallExpr]bool{}, rawUse: map[*ast.CallExpr]bool{}, discarded: map[*ast.CallExpr]bool{}}
	discard := func(e ast.Expr) {
		if call, ok := ast.Unparen(e).(*ast.CallExpr); ok && isStrip(call, imports) {
			a.discarded[call] = true
		}
	}
	isBlank := func(e ast.Expr) bool { id, ok := e.(*ast.Ident); return ok && id.Name == "_" }
	ast.Inspect(fd.Body, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.CallExpr:
			if isReadSite(n, imports) {
				a.sites = append(a.sites, n)
			}
		case *ast.ExprStmt:
			discard(n.X)
		case *ast.AssignStmt:
			if len(n.Lhs) == len(n.Rhs) {
				for i, l := range n.Lhs {
					if isBlank(l) {
						discard(n.Rhs[i])
					}
				}
			}
		case *ast.ValueSpec:
			if len(n.Names) == len(n.Values) {
				for i, nm := range n.Names {
					if isBlank(nm) {
						discard(n.Values[i])
					}
				}
			}
		}
		return true
	})
	a.visit(fd.Body)
	return a
}

// stripped reports whether a read site's text reaches StripGoComments and
// is matched nowhere raw.
func (a *stripAnalysis) stripped(call *ast.CallExpr) bool { return a.reached[call] && !a.rawUse[call] }

func varKey(id *ast.Ident) any {
	if id.Obj != nil {
		return id.Obj
	}
	return id.Name
}

func (a *stripAnalysis) set(lhs ast.Expr, v valueInfo) {
	if id, ok := lhs.(*ast.Ident); ok && id.Name != "_" {
		a.env[varKey(id)] = v
		return
	}
	a.eval(lhs) // an index or a field written: its operands are read
}

// visit walks statements in source order: assignments, declarations and
// ranges bind values; every other expression is evaluated where it stands.
func (a *stripAnalysis) visit(n ast.Node) {
	ast.Inspect(n, func(c ast.Node) bool {
		switch c := c.(type) {
		case nil:
			return false
		case *ast.AssignStmt:
			vals := make([]valueInfo, len(c.Rhs))
			for i, r := range c.Rhs {
				vals[i] = a.eval(r)
			}
			for i, l := range c.Lhs {
				switch {
				case len(c.Rhs) == len(c.Lhs):
					a.set(l, vals[i])
				case i == 0 && len(c.Rhs) == 1:
					a.set(l, vals[0]) // v, err := f(...): the value is the first
				default:
					a.set(l, valueInfo{})
				}
			}
			return false
		case *ast.ValueSpec:
			vals := make([]valueInfo, len(c.Values))
			for i, v := range c.Values {
				vals[i] = a.eval(v)
			}
			for i, nm := range c.Names {
				switch {
				case len(vals) == len(c.Names):
					a.set(nm, vals[i])
				case i == 0 && len(vals) == 1:
					a.set(nm, vals[0])
				}
			}
			return false
		case *ast.RangeStmt:
			x := a.eval(c.X)
			if c.Key != nil {
				key := valueInfo{}
				if c.Value == nil && x.seq {
					key = valueInfo{raw: x.raw, clean: x.clean} // the piece (R2B-1)
				}
				a.set(c.Key, key)
			}
			if c.Value != nil {
				a.set(c.Value, x)
			}
			a.visit(c.Body)
			return false
		case ast.Expr:
			a.eval(c)
			return false
		}
		return true
	})
}

// eval is what an expression's value holds; it records the strips and the
// raw matches it contains on the way.
func (a *stripAnalysis) eval(e ast.Expr) valueInfo {
	switch e := e.(type) {
	case nil:
		return valueInfo{}
	case *ast.Ident:
		return a.env[varKey(e)]
	case *ast.ParenExpr:
		return a.eval(e.X)
	case *ast.StarExpr:
		return a.eval(e.X)
	case *ast.UnaryExpr:
		return a.eval(e.X)
	case *ast.SelectorExpr:
		return a.eval(e.X)
	case *ast.TypeAssertExpr:
		return a.eval(e.X)
	case *ast.BinaryExpr:
		return union(a.eval(e.X), a.eval(e.Y))
	case *ast.IndexExpr:
		a.eval(e.Index)
		return a.eval(e.X)
	case *ast.IndexListExpr:
		return a.eval(e.X)
	case *ast.SliceExpr:
		a.eval(e.Low)
		a.eval(e.High)
		a.eval(e.Max)
		return a.eval(e.X)
	case *ast.KeyValueExpr:
		a.eval(e.Key)
		return a.eval(e.Value)
	case *ast.CompositeLit:
		var vs []valueInfo
		for _, el := range e.Elts {
			vs = append(vs, a.eval(el))
		}
		return union(vs...)
	case *ast.FuncLit:
		a.visit(e.Body)
		return valueInfo{}
	case *ast.CallExpr:
		return a.evalCall(e)
	}
	return valueInfo{}
}

func (a *stripAnalysis) evalCall(call *ast.CallExpr) valueInfo {
	recv := valueInfo{}
	if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
		recv = a.eval(sel.X) // a method's receiver (or a package: nothing)
	} else if lit, ok := call.Fun.(*ast.FuncLit); ok {
		a.visit(lit.Body)
	}
	args := make([]valueInfo, len(call.Args))
	byArg := map[ast.Expr]valueInfo{}
	for i, arg := range call.Args {
		args[i] = a.eval(arg)
		byArg[arg] = args[i]
	}
	all := union(append([]valueInfo{recv}, args...)...)
	switch {
	case isStrip(call, a.imports):
		if !a.discarded[call] { // a thrown-away strip strips nothing (R2B-2)
			for s := range all.raw {
				a.reached[s] = true
			}
		}
		return valueInfo{clean: true}
	case isReadSite(call, a.imports):
		_, n := callName(call, a.imports)
		if readsSourceArg[n] && len(args) > 1 {
			if src := args[1]; len(src.raw) == 0 && src.clean {
				a.reached[call] = true // a part of a stripped text is stripped
				return valueInfo{clean: true}
			}
			out := union(args[1])
			if out.raw == nil {
				out.raw = map[*ast.CallExpr]bool{}
			}
			out.raw[call] = true
			return out
		}
		return valueInfo{raw: map[*ast.CallExpr]bool{call: true}}
	case isMatcher(call, a.imports):
		for _, arg := range searchedArgs(call, a.imports) {
			for s := range byArg[arg].raw {
				a.rawUse[s] = true
			}
		}
	}
	if q, n := callName(call, a.imports); (q == "strings" || q == "bytes") && iterFuncs[n] {
		all.seq = true
	}
	return all
}

// commentStripSites scans every test file of the module: the unstripped
// sites per "<file> <function>", and the read sites examined.
func commentStripSites(t *testing.T) (map[string]int, int) {
	t.Helper()
	root := srctest.Root(t)
	found := map[string]int{}
	examined := 0
	for _, dir := range []string{"internal", "cmd", "scripts"} {
		err := filepath.WalkDir(filepath.Join(root, dir), func(p string, d os.DirEntry, err error) error {
			if err != nil || d.IsDir() || !strings.HasSuffix(p, "_test.go") {
				return err
			}
			rel := filepath.ToSlash(must(filepath.Rel(root, p)))
			if strings.Contains(rel, "/testdata/") {
				return nil
			}
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, p, nil, parser.ParseComments)
			if err != nil {
				return err
			}
			byFunc, n := unstrippedReads(fset, f)
			examined += n
			for fn, c := range byFunc {
				found[rel+" "+fn] += c
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	return found, examined
}

// TestSourcePinsStripCommentsOnlyShrinks is the ratchet.
func TestSourcePinsStripCommentsOnlyShrinks(t *testing.T) {
	root := srctest.Root(t)
	baselinePath := filepath.Join(root, "scripts", "comment_strip_baseline.txt")
	found, examined := commentStripSites(t)
	// The denominator: the read sites examined, stripped or not.
	srctest.MinCount(t, "Go source read sites examined", examined, 1000)
	keys := make([]string, 0, len(found))
	for k := range found {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if os.Getenv("COMMENT_STRIP_WRITE_BASELINE") != "" {
		var b strings.Builder
		b.WriteString("# Source pins that read Go source and do not strip its comments: \"<test file> <function> <unstripped sites>\". Shrink-only (comment_strip_ratchet_test.go).\n")
		for _, k := range keys {
			fmt.Fprintf(&b, "%s %d\n", k, found[k])
		}
		if err := os.WriteFile(baselinePath, []byte(b.String()), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	baseline := map[string]int{}
	for _, line := range strings.Split(srctest.Read(t, "scripts/comment_strip_baseline.txt"), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		n, err := strconv.Atoi(line[i+1:])
		if i < 0 || err != nil {
			t.Fatalf("baseline line %q is not \"<test file> <function> <count>\"", line)
		}
		baseline[line[:i]] = n
	}
	for _, k := range keys {
		if found[k] > baseline[k] {
			t.Errorf("%s reads Go source %d time(s) without srctest.StripGoComments (the baseline allows %d): strip the comments before matching, or mark a pin that reads them on purpose with %q and the reason; the baseline only shrinks", k, found[k], baseline[k], commentsKeptMarker)
		}
	}
	for b, n := range baseline {
		if found[b] < n {
			t.Errorf("%s has %d unstripped read(s) now and the baseline says %d: lower its line (or remove it at 0); the list only shrinks", b, found[b], n)
		}
	}
}

// The ratchet's analysis on code written for it: every arm that counts a
// site as stripped, the marker, and what is not a site.
func TestCommentStripAnalysisArms(t *testing.T) {
	const src = `package p

func direct(t *testing.T) {
	body := srctest.StripGoComments(srctest.FuncBody(t, srctest.Read(t, "a.go"), "func f("))
	_ = body
}

func viaName(t *testing.T) {
	src := srctest.Read(t, "a.go")
	body := srctest.FuncBody(t, src, "func f(")
	if strings.Contains(srctest.StripGoComments(body), "x") {
	}
}

func viaReadFile(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("..", "db", "a.go"))
	_ = err
	src := string(raw)
	_ = strings.Contains(srctest.StripGoComments(src), "x") // a strip whose result is used (R2B-2)
}

func viaRange(t *testing.T) {
	for _, s := range srctest.PackageFiles(t, "internal/x", 1) {
		_ = strings.Contains(srctest.StripGoComments(s), "x")
	}
	files := srctest.PackageFiles(t, "internal/x", 1)
	for name, s := range files {
		_ = name
		_ = strings.Contains(srctest.StripGoComments(s), "x")
	}
}

func viaStrippedReader(t *testing.T) {
	src := srctest.Read(t, "a.go")
	_ = strings.Contains(srctest.StripGoComments(srctest.TypeBody(t, src, "T")), "x")
}

func plain(t *testing.T) {
	body := srctest.PackageFunc(t, "internal/x", "func f(")
	if !strings.Contains(body, "x") {
	}
	src := srctest.Read(t, "internal/x/a.go")
	_ = strings.Contains(src, "y")
}

func marked(t *testing.T) {
	// comments-kept: this pin reads the doc comment.
	doc := srctest.FuncBody(t, srctest.Read(t, "a.go"), "func f(")
	_ = doc
}

func notSites(t *testing.T) {
	_ = srctest.Read(t, "docs/guide/x.md")
	_, _ = os.ReadFile(path)
	_ = srctest.Root(t)
}
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "arms_test.go", src, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	got, examined := unstrippedReads(fset, f)
	// direct 2, viaName 2, viaReadFile 1, viaRange 2, viaStrippedReader 2,
	// plain 2, marked 2.
	if examined != 13 {
		t.Errorf("examined %d read sites, want 13", examined)
	}
	if want := map[string]int{"plain": 2}; !reflect.DeepEqual(got, want) {
		t.Errorf("unstripped sites by function: %v, want %v", got, want)
	}
}

// The escapes review round 1 of 0.29.297 found (C2): the analysis tracked
// NAMES, so a read counted as stripped when its name reached
// StripGoComments anywhere in the function, even when the raw text was also
// matched. Each case is an arm of the value analysis, red on the name one.
func TestCommentStripAnalysisSeesTheEscapes(t *testing.T) {
	for _, c := range []struct {
		name string
		src  string
		want map[string]int // unstripped sites by function
		n    int            // read sites examined
	}{
		{"a name both stripped and matched raw", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	body := srctest.StripGoComments(src)
	_ = strings.Contains(body, "x")
	_ = strings.Contains(src, "y")
}`, map[string]int{"f": 1}, 1},
		{"a discarded strip", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	_ = srctest.StripGoComments(src)
	if strings.Contains(src, "x") {
	}
}`, map[string]int{"f": 1}, 1},
		{"a shadowed name", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	{
		src := srctest.Read(t, "b.go")
		_ = regexp.MustCompile("y").MatchString(src)
	}
	_ = strings.Contains(srctest.StripGoComments(src), "x")
}`, map[string]int{"f": 1}, 2},
		{"an alias import", `package p
import st "github.com/aveloxis/aveloxis/internal/srctest"
func f(t *testing.T) {
	body := st.FuncBody(t, st.Read(t, "a.go"), "func f(")
	_ = strings.Contains(body, "x")
	ok := strings.Contains(st.StripGoComments(st.PackageFunc(t, "internal/x", "func g(")), "y")
	_ = ok
}`, map[string]int{"f": 2}, 3},
		{"a stripped text reassigned to its name is stripped", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	src = srctest.StripGoComments(src)
	_ = strings.Contains(src, "x")
	for _, body := range srctest.FuncParts(t, srctest.StripGoComments(srctest.Read(t, "b.go"))) {
		_ = strings.HasPrefix(body, "func")
	}
	clean := srctest.FuncBody(t, srctest.StripGoComments(srctest.Read(t, "c.go")), "func g(")
	_ = strings.Index(clean, "z")
}`, nil, 4},
		{"a matcher of srctest and of bytes", `package p
func f(t *testing.T) {
	raw, _ := os.ReadFile("a.go")
	_ = bytes.Contains(raw, []byte("x"))
	_ = srctest.ContainsNormalized(srctest.PackageFunc(t, "internal/x", "func g("), "y")
}`, map[string]int{"f": 2}, 2},
		// Review round 2 of 0.29.297 (R2B-1): a range with a key alone over
		// an iterator binds the element to the key, which held no taint.
		{"a key-only range over an iterator of the raw text", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	_ = strings.Contains(srctest.StripGoComments(src), "y")
	for l := range strings.Lines(src) {
		_ = strings.HasPrefix(l, "func g(")
	}
}`, map[string]int{"f": 1}, 1},
		{"a key-only range over SplitSeq held in a name", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	_ = strings.Contains(srctest.StripGoComments(src), "y")
	parts := strings.SplitSeq(src, "\n")
	for l := range parts {
		_ = strings.HasPrefix(l, "func g(")
	}
}`, map[string]int{"f": 1}, 1},
		{"a key-only range over a map or a slice: the key is a name or an index", `package p
func f(t *testing.T) {
	files := srctest.PackageFiles(t, "internal/x", 1)
	for name := range files {
		_ = strings.HasSuffix(name, "_db.go")
		_ = strings.Contains(srctest.StripGoComments(files[name]), "x")
	}
	lines := strings.Split(srctest.StripGoComments(srctest.Read(t, "a.go")), "\n")
	for i := range lines {
		_ = strings.HasPrefix(lines[i], "func")
	}
}`, nil, 2},
		// R2B-2: a strip whose result is thrown away strips nothing.
		{"a dead strip", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	_ = srctest.StripGoComments(src)
	body := srctest.Read(t, "b.go")
	srctest.StripGoComments(body)
	if len(src)+len(body) == 0 {
	}
}`, map[string]int{"f": 2}, 2},
		// R2B-3: only the searched-in argument of a matcher reads its text;
		// a needle drawn from a value that holds raw text is no raw match.
		{"a needle from a raw-holding value is not a raw match", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	for _, tc := range []struct{ body, probe string }{{srctest.FuncBody(t, src, "func g("), "x"}} {
		body := srctest.StripGoComments(tc.body)
		_ = strings.Index(body, tc.probe)
		_ = strings.Contains(body, tc.probe)
		_ = strings.HasPrefix(body, tc.probe)
		_ = regexp.MustCompile(tc.probe).MatchString(body)
		_ = regexp.MustCompile("x").FindString(body)
		_, _ = regexp.MatchString(tc.probe, body)
	}
}`, nil, 2},
		{"the searched-in argument is still a raw match", `package p
func f(t *testing.T) {
	src := srctest.Read(t, "a.go")
	_ = strings.Contains(srctest.StripGoComments(src), "y")
	_ = strings.HasPrefix(src, "package")
	other := srctest.Read(t, "b.go")
	_ = strings.Contains(srctest.StripGoComments(other), "y")
	_ = regexp.MustCompile("x").FindString(other)
	third := srctest.Read(t, "c.go")
	_ = strings.Contains(srctest.StripGoComments(third), "y")
	_, _ = regexp.MatchString("x", third)
}`, map[string]int{"f": 3}, 3},
	} {
		t.Run(c.name, func(t *testing.T) {
			fset := token.NewFileSet()
			f, err := parser.ParseFile(fset, "case_test.go", c.src, parser.ParseComments)
			if err != nil {
				t.Fatal(err)
			}
			got, examined := unstrippedReads(fset, f)
			if examined != c.n {
				t.Errorf("examined %d read sites, want %d", examined, c.n)
			}
			if len(got) == 0 && len(c.want) == 0 {
				return
			}
			if !reflect.DeepEqual(got, c.want) {
				t.Errorf("unstripped sites by function: %v, want %v", got, c.want)
			}
		})
	}
}
