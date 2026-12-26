// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

// The order of a goroutine's defers around its recover (0.30.4).
//
// safego.Recover writes a panic's line. Go runs deferred calls last-in
// first-out, so a release that is deferred AFTER the recover runs BEFORE
// it: the WaitGroup is done, the channel is closed or the slot is free
// while the line is still unwritten. Whoever waits on that release goes on
// (a tick writes its summary, a shutdown drain finishes), and a process
// that exits then loses the line.
//
// The rule this test holds: in a function that recovers through safego,
// every deferred release is followed, in source order, by a deferred
// safego.Recover or safego.RecoverWith. The later defer runs first, so the
// recover runs before the release.
//
// Two kinds of function are read:
//
//   - a function or function literal that defers safego.Recover or
//     safego.RecoverWith itself;
//   - a function literal handed to safego.Go. Go's own recover runs after
//     every defer of that function, so it counts as deferred before all of
//     them: a release deferred there needs a safego.Recover deferred after
//     it, inside the function.
//
// What counts as a release: a deferred close(ch), a deferred x.Done(), and
// a deferred call that holds, anywhere in its text, one of these as a
// statement: a close(ch), an x.Done(), a send, or a receive from a channel
// held in a variable or a field (`<-sem`, a slot handed back). A receive in
// a select case, or from a call (`<-ctx.Done()`), is a wait and not a
// release. A deferred call of a named function (a flag cleared, a
// single-flight mark removed) is not read: the scan cannot see what it
// releases.
//
// What the scan does not follow: a function the literal calls. A release
// deferred in a method that a literal handed to safego.Go only calls is not
// seen here.

import (
	"go/ast"
	"go/parser"
	"go/token"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// recoverOrderReviewed: a release that is deferred after the recover on
// purpose, keyed by file, the recover's label and the release, with who
// waits on it and why that waiter may go on first. The list only shrinks.
var recoverOrderReviewed = map[string]string{
	"internal/scheduler/activity_history.go activity-history-worker <-sem":             "the slot lets the tick's loop start its next worker; the tick ends on wg.Done, which is deferred before the recover",
	"internal/platform/github/contributor_history.go contributor-history-window <-sem": "the slot lets another window of the same contributor start; the caller waits on wg.Done, which is deferred before the recover",
}

// recoverOrderCounts is what a scan examined: the denominator.
type recoverOrderCounts struct {
	recovers   int // deferred safego.Recover and safego.RecoverWith calls read
	goLiterals int // function literals handed to safego.Go read
	releases   int // deferred releases found in those functions
}

func (c *recoverOrderCounts) add(o recoverOrderCounts) {
	c.recovers += o.recovers
	c.goLiterals += o.goLiterals
	c.releases += o.releases
}

// safegoName is the name a file binds the safego package to: "" when it
// does not import it, "." for a dot import.
func safegoName(f *ast.File) string {
	for _, imp := range f.Imports {
		if p, err := strconv.Unquote(imp.Path.Value); err == nil && strings.HasSuffix(p, "/internal/safego") {
			if imp.Name != nil {
				return imp.Name.Name
			}
			return "safego"
		}
	}
	return ""
}

// safegoCall reports whether call is bound.fn(...) for one of the names.
func safegoCall(call *ast.CallExpr, bound string, names ...string) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	if pkg, ok := sel.X.(*ast.Ident); !ok || pkg.Name != bound {
		return false
	}
	for _, n := range names {
		if sel.Sel.Name == n {
			return true
		}
	}
	return false
}

// labelArg is the string literal at args[i], or "?".
func labelArg(args []ast.Expr, i int) string {
	if i < len(args) {
		if lit, ok := args[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
			if s, err := strconv.Unquote(lit.Value); err == nil {
				return s
			}
		}
	}
	return "?"
}

// releaseCall is the release a call expression is ("" when it is none):
// close(ch) or x.Done().
func releaseCall(call *ast.CallExpr) string {
	if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "close" && len(call.Args) == 1 {
		return "close(" + exprText(call.Args[0]) + ")"
	}
	if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Done" && len(call.Args) == 0 {
		return exprText(sel.X) + ".Done()"
	}
	return ""
}

// releaseIn is the first release in the text of a deferred call ("" when
// there is none). The call itself may be the release; so may a statement of
// a function literal in it.
func releaseIn(call *ast.CallExpr) string {
	if r := releaseCall(call); r != "" {
		return r
	}
	found := ""
	var visit func(n ast.Node) bool
	visit = func(n ast.Node) bool {
		if found != "" {
			return false
		}
		switch x := n.(type) {
		case *ast.CommClause:
			// A receive in a select case is a wait. A send there answers a
			// waiter, and the case's body is read like any other code.
			if send, ok := x.Comm.(*ast.SendStmt); ok {
				found = exprText(send.Chan) + " <- ..."
				return false
			}
			for _, st := range x.Body {
				ast.Inspect(st, visit)
			}
			return false
		case *ast.SendStmt:
			found = exprText(x.Chan) + " <- ..."
		case *ast.DeferStmt:
			found = releaseCall(x.Call)
		case *ast.ExprStmt:
			switch e := x.X.(type) {
			case *ast.CallExpr:
				found = releaseCall(e)
			case *ast.UnaryExpr:
				// `<-sem` hands a slot back. A receive from a call
				// (`<-ctx.Done()`, `<-time.After(d)`) waits for something.
				if _, fromCall := e.X.(*ast.CallExpr); e.Op == token.ARROW && !fromCall {
					found = "<-" + exprText(e.X)
				}
			}
		}
		return found == ""
	}
	ast.Inspect(call, visit)
	return found
}

// ownDefers returns the defer statements of a function body in source
// order: its own, at any depth of blocks, and not those of a function
// literal inside it.
func ownDefers(body *ast.BlockStmt) []*ast.DeferStmt {
	var out []*ast.DeferStmt
	ast.Inspect(body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			return false
		case *ast.DeferStmt:
			out = append(out, x)
			return false
		}
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].Pos() < out[j].Pos() })
	return out
}

// recoverBeforeRelease is the rule: the release at position i of a
// function's defers is covered when a recover is deferred after it.
func recoverBeforeRelease(recoverAt []int, i int) bool {
	for _, r := range recoverAt {
		if r > i {
			return true
		}
	}
	return false
}

// recoverOrderFindings reads one parsed file. Each finding is keyed "file
// label release" and carries its message.
func recoverOrderFindings(file string, f *ast.File) (findings map[string]string, counts recoverOrderCounts) {
	findings = map[string]string{}
	bound := safegoName(f)
	if bound == "" {
		return findings, counts
	}
	if bound == "." {
		findings[file+" (dot import of safego)"] = "a dot import of safego: its calls cannot be told from the file's own; import it by name"
		return findings, counts
	}
	// The function literals handed to safego.Go, with the label of each.
	underGo := map[*ast.FuncLit]string{}
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || !safegoCall(call, bound, "Go") {
			return true
		}
		label := labelArg(call.Args, 1)
		if len(call.Args) == 3 {
			if lit, ok := call.Args[2].(*ast.FuncLit); ok {
				underGo[lit] = label
				return true
			}
		}
		findings[file+" "+label+" (not a function literal)"] = "safego.Go is handed something other than a function literal, so its defers cannot be read here: hand it a literal that calls the function"
		return true
	})
	read := func(body *ast.BlockStmt, goLabel string, isGo bool) {
		defers := ownDefers(body)
		var recoverAt []int
		label := goLabel
		releases := map[int]string{}
		for i, d := range defers {
			if safegoCall(d.Call, bound, "Recover", "RecoverWith") {
				if len(recoverAt) == 0 {
					label = labelArg(d.Call.Args, 1)
				}
				recoverAt = append(recoverAt, i)
				continue
			}
			if r := releaseIn(d.Call); r != "" {
				releases[i] = r
			}
		}
		if len(recoverAt) == 0 && !isGo {
			return // not a function that recovers through safego
		}
		counts.recovers += len(recoverAt)
		if isGo {
			counts.goLiterals++
		}
		counts.releases += len(releases)
		for i, r := range releases {
			if recoverBeforeRelease(recoverAt, i) {
				continue
			}
			msg := "the release `" + r + "` is deferred after the recover, so it runs BEFORE it (deferred calls run last-in first-out): whoever waits on it goes on before the panic's line is written. Defer the release first and safego.Recover after it."
			if isGo && len(recoverAt) == 0 {
				msg = "the function handed to safego.Go defers the release `" + r + "`. Go's own recover runs after every defer of that function, so the release runs before the panic's line is written. Defer safego.Recover inside the function, after the release."
			}
			findings[file+" "+label+" "+r] = msg
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncDecl:
			if x.Body != nil {
				read(x.Body, "", false)
			}
		case *ast.FuncLit:
			label, isGo := underGo[x]
			read(x.Body, label, isGo)
		}
		return true
	})
	return findings, counts
}

func TestSafegoRecoverRunsBeforeTheReleaseACallerWaitsOn(t *testing.T) {
	found := map[string]string{}
	var counts recoverOrderCounts
	files := 0
	for _, dir := range []string{"internal", "cmd"} {
		for file, f := range parsedSources(t, dir, true, 0) {
			files++
			fs, c := recoverOrderFindings(file, f)
			counts.add(c)
			for k, v := range fs {
				found[k] = v
			}
		}
	}
	srctest.MinCount(t, "non-test files scanned for the order of a recover and a release", files, 300)
	srctest.MinCount(t, "deferred safego.Recover and safego.RecoverWith calls read", counts.recovers, 20)
	srctest.MinCount(t, "function literals handed to safego.Go read", counts.goLiterals, 20)
	srctest.MinCount(t, "deferred releases read in those functions", counts.releases, 12)
	t.Logf("read %d deferred recovers, %d function literals handed to safego.Go and %d deferred releases in %d files", counts.recovers, counts.goLiterals, counts.releases, files)
	var keys []string
	for k := range found {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if recoverOrderReviewed[k] == "" {
			t.Errorf("%s: %s", k, found[k])
		}
	}
	for k := range recoverOrderReviewed {
		if found[k] == "" {
			t.Errorf("recoverOrderReviewed lists %q, which is gone or in order now: remove it (the list only shrinks)", k)
		}
	}
}

// The rule itself: a release is covered by a recover deferred AFTER it,
// and by no other.
func TestRecoverBeforeReleaseIsTheLaterDefer(t *testing.T) {
	for _, tc := range []struct {
		recoverAt []int
		release   int
		want      bool
	}{
		{[]int{1}, 0, true},     // release, then recover: the recover runs first
		{[]int{0}, 1, false},    // recover, then release: the release runs first
		{nil, 0, false},         // no recover of the function's own
		{[]int{0, 2}, 1, true},  // a second recover after the release
		{[]int{0, 1}, 2, false}, // every recover is before the release
		{[]int{3}, 3, false},    // a position is never after itself
	} {
		if got := recoverBeforeRelease(tc.recoverAt, tc.release); got != tc.want {
			t.Errorf("recoverBeforeRelease(%v, %d) = %v, want %v", tc.recoverAt, tc.release, got, tc.want)
		}
	}
}

// The scan over planted functions, one per shape, with the findings and
// the counts each must give.
func TestSafegoRecoverOrderScanReadsPlantedBodies(t *testing.T) {
	const head = "package x\nimport \"example.org/m/internal/safego\"\n"
	for _, tc := range []struct {
		name string
		src  string
		want []string // finding keys
		n    recoverOrderCounts
	}{
		{
			name: "the recover is deferred last: it runs first",
			src:  head + `func a() { defer wg.Done(); defer safego.Recover(l, "last") }`,
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "the recover is deferred first and a Done after it",
			src:  head + `func a() { defer safego.Recover(l, "first"); defer wg.Done() }`,
			want: []string{"x.go first wg.Done()"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "RecoverWith is a recover too",
			src:  head + `func a() { defer safego.RecoverWith(l, "with", func(any) {}); defer wg.Done() }`,
			want: []string{"x.go with wg.Done()"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "no release at all",
			src:  head + `func a() { defer safego.Recover(l, "none"); defer cancel(); defer t.Stop(); defer mu.Unlock() }`,
			n:    recoverOrderCounts{recovers: 1},
		},
		{
			name: "a deferred call of a named function is not read",
			src:  head + `func a() { defer safego.Recover(l, "named"); defer c.endRefresh(k); defer active.Store(false) }`,
			n:    recoverOrderCounts{recovers: 1},
		},
		{
			name: "a release in a nested function literal is that literal's",
			src:  head + `func a() { defer safego.Recover(l, "outer"); go func() { defer wg.Done() }(); f := func() { defer close(ch) }; f() }`,
			n:    recoverOrderCounts{recovers: 1},
		},
		{
			name: "a deferred literal that calls Done is a release",
			src:  head + `func a() { defer safego.Recover(l, "wrapper"); defer func() { n++; wg.Done() }() }`,
			want: []string{"x.go wrapper wg.Done()"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a slot handed back after the recover",
			src:  head + `func a() { defer safego.Recover(l, "slot"); defer func() { <-sem }() }`,
			want: []string{"x.go slot <-sem"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a slot handed back before the recover",
			src:  head + `func a() { defer func() { <-sem }(); defer safego.Recover(l, "slot") }`,
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "two closes after the recover are two findings",
			src:  head + `func a() { defer safego.Recover(l, "closes"); defer close(jobs); defer close(w.done) }`,
			want: []string{"x.go closes close(jobs)", "x.go closes close(w.done)"},
			n:    recoverOrderCounts{recovers: 1, releases: 2},
		},
		{
			name: "a send in a deferred literal",
			src:  head + `func a() { defer safego.Recover(l, "send"); defer func() { done <- struct{}{} }() }`,
			want: []string{"x.go send done <- ..."},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a send in a select case of a deferred literal",
			src:  head + `func a() { defer safego.Recover(l, "trysend"); defer func() { select { case errs <- err: default: } }() }`,
			want: []string{"x.go trysend errs <- ..."},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a receive in a select case is a wait, not a release",
			src:  head + `func a() { defer safego.Recover(l, "wait"); defer func() { select { case <-ctx.Done(): case v := <-in: _ = v } }() }`,
			n:    recoverOrderCounts{recovers: 1},
		},
		{
			name: "a receive from a call is a wait, and Done() read as a value is no release",
			src:  head + `func a() { defer safego.Recover(l, "waits"); defer func() { <-ctx.Done(); <-time.After(d); c := ctx.Done(); _ = c }() }`,
			n:    recoverOrderCounts{recovers: 1},
		},
		{
			name: "a receive in a select inside a select case's body is still a wait",
			src:  head + `func a() { defer safego.Recover(l, "nested"); defer func() { select { case <-a: select { case <-sem: default: } } }() }`,
			n:    recoverOrderCounts{recovers: 1},
		},
		{
			name: "a slot held in a field",
			src:  head + `func a() { defer safego.Recover(l, "field"); defer func() { <-s.sem }() }`,
			want: []string{"x.go field <-s.sem"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a Done deferred inside a deferred literal",
			src:  head + `func a() { defer safego.Recover(l, "inner defer"); defer func() { defer wg.Done(); flush() }() }`,
			want: []string{"x.go inner defer wg.Done()"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a release in the body of a select case",
			src:  head + `func a() { defer safego.Recover(l, "casebody"); defer func() { select { case <-ctx.Done(): close(out) } }() }`,
			want: []string{"x.go casebody close(out)"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a close inside a literal handed to a deferred call",
			src:  head + `func a() { defer safego.Recover(l, "once"); defer once.Do(func() { close(ch) }) }`,
			want: []string{"x.go once close(ch)"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a release deferred in a branch is still the function's",
			src:  head + `func a() { defer safego.Recover(l, "branch"); if ok { defer wg.Done() } }`,
			want: []string{"x.go branch wg.Done()"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a release between two recovers is covered by the later one",
			src:  head + `func a() { defer safego.Recover(l, "one"); defer wg.Done(); defer safego.Recover(l, "two") }`,
			n:    recoverOrderCounts{recovers: 2, releases: 1},
		},
		{
			name: "one release before the recover and one after",
			src:  head + `func a() { defer wg.Done(); defer safego.Recover(l, "mixed"); defer func() { <-sem }() }`,
			want: []string{"x.go mixed <-sem"},
			n:    recoverOrderCounts{recovers: 1, releases: 2},
		},
		{
			name: "a function with a release and no safego recover is not read",
			src:  head + `func a() { defer wg.Done(); defer other.Recover(l, "other"); safego.Recover(l, "not deferred") }`,
		},
		{
			name: "a literal handed to safego.Go with no defer",
			src:  head + `func a() { safego.Go(l, "plain", func() { run() }) }`,
			n:    recoverOrderCounts{goLiterals: 1},
		},
		{
			name: "a literal handed to safego.Go that defers a release",
			src:  head + `func a() { safego.Go(l, "tracked", func() { defer wg.Done(); run() }) }`,
			want: []string{"x.go tracked wg.Done()"},
			n:    recoverOrderCounts{goLiterals: 1, releases: 1},
		},
		{
			name: "the same with a recover deferred after the release",
			src:  head + `func a() { safego.Go(l, name, func() { defer wg.Done(); defer safego.Recover(l, name); run() }) }`,
			n:    recoverOrderCounts{recovers: 1, goLiterals: 1, releases: 1},
		},
		{
			name: "the same with the recover deferred before the release",
			src:  head + `func a() { safego.Go(l, "tracked", func() { defer safego.Recover(l, "inner"); defer close(done); run() }) }`,
			want: []string{"x.go inner close(done)"},
			n:    recoverOrderCounts{recovers: 1, goLiterals: 1, releases: 1},
		},
		{
			name: "a release in a function the literal calls is not followed",
			src:  head + `func a() { safego.Go(l, "calls", func() { w.run(done) }) }` + "\n" + `func (w *W) run(done chan struct{}) { defer close(done) }`,
			n:    recoverOrderCounts{goLiterals: 1},
		},
		{
			name: "safego.Go handed a function value cannot be read",
			src:  head + `func a() { safego.Go(l, "value", w.run) }`,
			want: []string{"x.go value (not a function literal)"},
		},
		{
			name: "a renamed import is read",
			src:  "package x\nimport sg \"example.org/m/internal/safego\"\n" + `func a() { defer sg.Recover(l, "renamed"); defer wg.Done(); defer safego.Recover(l, "not the package") }`,
			want: []string{"x.go renamed wg.Done()"},
			n:    recoverOrderCounts{recovers: 1, releases: 1},
		},
		{
			name: "a dot import is reported",
			src:  "package x\nimport . \"example.org/m/internal/safego\"\n" + `func a() { defer Recover(l, "dot"); defer wg.Done() }`,
			want: []string{"x.go (dot import of safego)"},
		},
		{
			name: "a file that does not import safego is not read",
			src:  "package x\n" + `func a() { defer safego.Recover(l, "no import"); defer wg.Done() }`,
		},
	} {
		f, err := parser.ParseFile(token.NewFileSet(), "x.go", tc.src, 0)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		findings, n := recoverOrderFindings("x.go", f)
		var got []string
		for k := range findings {
			got = append(got, k)
		}
		sort.Strings(got)
		want := append([]string(nil), tc.want...)
		sort.Strings(want)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: findings %q, want %q", tc.name, got, want)
		}
		if n != tc.n {
			t.Errorf("%s: examined %+v, want %+v", tc.name, n, tc.n)
		}
	}
}
