// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package scripts

import (
	"go/ast"
	"go/token"
)

// The background rule of the shutdown-classification ratchet.
//
// A stop ends a context that was made to be ended: one from
// signal.NotifyContext, a request's, a worker's. It cannot end
// context.Background(), nor a context cut loose from its parent with
// context.WithoutCancel, nor a context whose only end is a deadline the code
// set itself, and a deadline that runs out is a failure to log. A failure
// log whose producing statement runs on such a context cannot be reached by
// a stop, and needs no classification.
//
// The rule reads that from the code, so it stops holding when the code
// changes: a command given a signal context loses it for every log under
// that context at once, where a list of reviewed sites would go on saying
// they are fine.

// shutdownIndex holds the audited functions by package directory, for the
// callers the background rule reads.
type shutdownIndex struct {
	decls []*shutdownDecl
	byDir map[string][]*shutdownDecl
}

// shutdownDecl is one audited function and its parsed body, read once.
type shutdownDecl struct {
	fn     shutdownFunc
	parsed bool
	body   *shutdownBody
	err    error
}

func newShutdownIndex(fns []shutdownFunc) *shutdownIndex {
	ix := &shutdownIndex{byDir: map[string][]*shutdownDecl{}}
	for _, f := range fns {
		d := &shutdownDecl{fn: f}
		ix.decls = append(ix.decls, d)
		ix.byDir[f.dir] = append(ix.byDir[f.dir], d)
	}
	return ix
}

// read parses the function's body behind its receiver and parameters.
func (d *shutdownDecl) read() (*shutdownBody, error) {
	if !d.parsed {
		d.body, d.err = parseShutdownFunc(d.fn)
		d.parsed = true
	}
	return d.body, d.err
}

// producerOnBackground reports whether no stop can end the context of the
// statement at prodAt, the one that produced a log's error.
//
// It holds when the statement names at least one context, and every context
// it names is one of these:
//
//   - context.Background(), context.WithoutCancel(parent) whatever the
//     parent (detachedContext), or a variable every assignment of which is
//     one of these;
//   - the context of context.WithTimeout or context.WithDeadline over one of
//     these, when its cancel function is only ever deferred: such a context
//     ends at its deadline or when the function returns;
//   - a parameter of the audited function that the body never assigns,
//     when every call of the function in its package fills it with one of
//     these. The function must be called at least once, be used only by
//     being called, and be out of reach of other packages (unexported, or in
//     a command's package). Its package's functions and package-level
//     variables are all read for calls and uses of it; one of them that
//     does not parse may hold a call the rule cannot see, and refuses it.
//
// The contexts a statement names are the ones contextsOf reads, which is
// what makes a statement ctx-bound to producerNamesContext: one reading for
// both, so a statement cannot be bound by a context this rule does not judge.
//
// DECIDED (the safe direction): everything else is refused, and the log is
// reported: a context under an import alias, context.TODO, WithCancel,
// WithValue, a field, a package-level variable, a method's result
// (r.Context(), cmd.Context()), a parameter of a function literal, a
// variable some assignment fills another way or none fills, a cancel
// function that is called or handed on, a function used as a value, a
// statement that calls a method named Context, and the expression a
// `for ... range` runs over. Do not widen the reading to admit them one
// spelling at a time: a site the rule cannot read is reviewed in
// shutdownReviewed.
//
// context.WithoutCancel is read, and is not on that list: the sites that
// detach a write from the stop hold its context under the name detached,
// and each rests on that one fact. The rule reads the fact from the code; a
// list of entries would go on saying it after the code changed.
//
// KNOWN LIMITS. A method is matched to its calls by name alone, so a call of
// the same method name on another type is read as a call of it: that can
// only refuse. A context the statement takes under a name contextsOf does
// not read is not judged, as producerNamesContext does not read it either.
func (ix *shutdownIndex) producerOnBackground(d *shutdownDecl, prodAt int) bool {
	body, err := d.read()
	if err != nil {
		return false
	}
	values, ranged, found := body.producingValues(prodAt)
	if !found || ranged {
		return false
	}
	contexts := body.contextsOf(values)
	for _, named := range contexts {
		if !ix.background(d, named, map[any]bool{}) {
			return false
		}
	}
	return len(contexts) > 0
}

// background reports whether expr is a context no stop can end, read in the
// function d. seen holds the variables and parameters being decided: one
// that is reached again is being filled from itself (`ctx, cancel =
// context.WithTimeout(ctx, d)`, a function that calls itself), which adds no
// other source.
func (ix *shutdownIndex) background(d *shutdownDecl, expr ast.Expr, seen map[any]bool) bool {
	switch x := expr.(type) {
	case *ast.ParenExpr:
		return ix.background(d, x.X, seen)
	case *ast.CallExpr:
		return isContextCall(x, "Background") && len(x.Args) == 0 || detachedContext(x)
	case *ast.Ident:
		return ix.backgroundVar(d, x, seen)
	}
	return false
}

// detachedContext reports whether call is context.WithoutCancel(parent): a
// context that is not cancelled when its parent is, whatever the parent. A
// stop cannot end it, as it cannot end context.Background().
func detachedContext(call *ast.CallExpr) bool {
	return isContextCall(call, "WithoutCancel") && len(call.Args) == 1
}

// isContextCall reports whether call is context.<one of names>(…), with
// context the imported package and not a variable of that name.
func isContextCall(call *ast.CallExpr, names ...string) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok || pkg.Name != "context" || pkg.Obj != nil {
		return false
	}
	for _, name := range names {
		if sel.Sel.Name == name {
			return true
		}
	}
	return false
}

// backgroundVar reports whether the variable or parameter id names is a
// context no stop can end.
func (ix *shutdownIndex) backgroundVar(d *shutdownDecl, id *ast.Ident, seen map[any]bool) bool {
	obj := id.Obj
	if obj == nil || obj.Kind != ast.Var {
		return false // a package-level name, or one the parser could not resolve
	}
	if seen[obj] {
		return true
	}
	seen[obj] = true
	body, err := d.read()
	if err != nil {
		return false
	}
	// Every assignment of the variable in the body, its declaration included.
	assigned, readable := body.assignmentsOf(id)
	if !readable {
		return false
	}
	switch decl := obj.Decl.(type) {
	case *ast.Field:
		param, own := paramIndex(body.decl, decl, obj.Name)
		if !own || len(assigned) > 0 {
			return false // a function literal's parameter, a receiver, or a parameter the body fills itself
		}
		return ix.callersPassBackground(d, param, seen)
	case *ast.AssignStmt, *ast.ValueSpec:
		if len(assigned) == 0 {
			return false // declared and never filled: nothing says what it is
		}
		for _, a := range assigned {
			if !ix.backgroundAssignment(d, a, seen) {
				return false
			}
		}
		return true
	}
	return false // the variable of a range, a type switch or a label
}

// shutdownAssignment is one assignment of a variable: the statement, and
// which of its left-hand names the variable is.
type shutdownAssignment struct {
	lhs  []ast.Expr
	rhs  []ast.Expr
	at   int
	stmt ast.Node
}

// assignmentsOf returns every assignment of the variable id names in the
// body: its declaration, when that gives it a value, and each later
// assignment. readable is false when the variable is written some other way
// the rule does not follow: its address is taken, or it is the variable of a
// range.
func (b *shutdownBody) assignmentsOf(id *ast.Ident) (assigned []shutdownAssignment, readable bool) {
	readable = true
	ast.Inspect(b.root, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			for i, l := range x.Lhs {
				if name, ok := l.(*ast.Ident); ok && name.Obj == id.Obj {
					assigned = append(assigned, shutdownAssignment{lhs: x.Lhs, rhs: x.Rhs, at: i, stmt: x})
				}
			}
		case *ast.ValueSpec:
			for i, name := range x.Names {
				if name.Obj == id.Obj && len(x.Values) > 0 {
					lhs := make([]ast.Expr, len(x.Names))
					for j, each := range x.Names {
						lhs[j] = each
					}
					assigned = append(assigned, shutdownAssignment{lhs: lhs, rhs: x.Values, at: i, stmt: x})
				}
			}
		case *ast.UnaryExpr:
			if name, ok := x.X.(*ast.Ident); ok && x.Op == token.AND && name.Obj == id.Obj {
				readable = false
			}
		case *ast.RangeStmt:
			for _, v := range []ast.Expr{x.Key, x.Value} {
				if name, ok := v.(*ast.Ident); ok && name.Obj == id.Obj {
					readable = false
				}
			}
		}
		return true
	})
	return assigned, readable
}

// backgroundAssignment reports whether one assignment fills its variable
// with a context no stop can end: a value that is one, or the context of a
// timeout or a deadline over one whose cancel function is only deferred.
func (ix *shutdownIndex) backgroundAssignment(d *shutdownDecl, a shutdownAssignment, seen map[any]bool) bool {
	if len(a.rhs) == len(a.lhs) {
		return ix.background(d, a.rhs[a.at], seen)
	}
	if len(a.rhs) != 1 || len(a.lhs) != 2 || a.at != 0 {
		return false
	}
	call, ok := a.rhs[0].(*ast.CallExpr)
	if !ok || !isContextCall(call, "WithTimeout", "WithDeadline") || len(call.Args) != 2 {
		return false
	}
	body, err := d.read()
	if err != nil {
		return false
	}
	return ix.background(d, call.Args[0], seen) && body.onlyDeferred(a.lhs[1])
}

// onlyDeferred reports whether a cancel function is never called but by a
// defer, and never handed on: `_`, or a variable every use of which is its
// declaration, an assignment to it, or `defer cancel()`.
func (b *shutdownBody) onlyDeferred(cancel ast.Expr) bool {
	name, ok := cancel.(*ast.Ident)
	if !ok {
		return false
	}
	if name.Name == "_" {
		return true
	}
	if name.Obj == nil {
		return false
	}
	only := true
	ast.Inspect(b.root, func(n ast.Node) bool {
		use, ok := n.(*ast.Ident)
		if !ok || use.Obj != name.Obj {
			return only
		}
		switch up := b.parents[use].(type) {
		case *ast.AssignStmt:
			for _, l := range up.Lhs {
				if l == ast.Expr(use) {
					return only
				}
			}
		case *ast.ValueSpec:
			for _, declared := range up.Names {
				if declared == use {
					return only
				}
			}
		case *ast.CallExpr:
			if deferred, ok := b.parents[up].(*ast.DeferStmt); ok && up.Fun == ast.Expr(use) && deferred.Call == up {
				return only
			}
		}
		only = false
		return false
	})
	return only
}

// paramIndex returns which parameter of fn the field declares name as, and
// whether it is one of fn's own parameters at all.
func paramIndex(fn *ast.FuncDecl, field *ast.Field, name string) (index int, own bool) {
	if fn.Type.Params == nil {
		return 0, false
	}
	for _, f := range fn.Type.Params.List {
		if f == field {
			for i, n := range f.Names {
				if n.Name == name {
					return index + i, true
				}
			}
			return 0, false
		}
		index += max(len(f.Names), 1)
	}
	return 0, false
}

// callersPassBackground reports whether every call of d in its package
// fills its parameter param with a context no stop can end. A function
// other packages can call, one that is never called, and one that is used
// as a value are refused: their callers are not all known.
func (ix *shutdownIndex) callersPassBackground(d *shutdownDecl, param int, seen map[any]bool) bool {
	if ast.IsExported(d.fn.name) && !d.fn.main {
		return false
	}
	method := d.fn.recv != ""
	calls := 0
	for _, caller := range ix.byDir[d.fn.dir] {
		body, err := caller.read()
		if err != nil {
			return false // a caller the audit cannot read may be a call it cannot see
		}
		all := true
		ast.Inspect(body.decl.Body, func(n ast.Node) bool {
			use, ok := n.(*ast.Ident)
			if !ok || use.Name != d.fn.name {
				return all
			}
			selector, selected := body.parents[use].(*ast.SelectorExpr)
			selected = selected && selector.Sel == use
			var callee ast.Expr = use
			switch {
			case method && !selected, !method && selected:
				return all // a method is named through a selector, a function without one
			case !method && use.Obj != nil:
				return all // a local variable of the same name
			case method:
				callee = selector
			}
			call, called := body.parents[callee].(*ast.CallExpr)
			if !called || call.Fun != callee || call.Ellipsis.IsValid() || len(call.Args) <= param {
				all = false // used as a value, or called in a way the rule does not read
				return false
			}
			calls++
			if !ix.background(caller, call.Args[param], seen) {
				all = false
			}
			return all
		})
		if !all {
			return false
		}
	}
	return calls > 0
}
