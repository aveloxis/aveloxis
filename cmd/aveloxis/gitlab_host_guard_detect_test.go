// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"testing"
)

// storeHandedOutSource is one file of synthetic cmd/aveloxis code: each
// function opens a store and does one thing with it. The functions named
// out* hand it to their caller; the functions named keep* do not.
const storeHandedOutSource = `package main

import "github.com/aveloxis/aveloxis/internal/db"

type holder struct{ st *db.PostgresStore }

var kept *db.PostgresStore

var byName = map[string]*db.PostgresStore{}

func outResultType() (*db.PostgresStore, error) {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	return store, err
}

func outField(h *holder) error {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	h.st = store
	return err
}

func outBareReturnNamedAlias() (h holder, err error) {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	h = holder{st: store}
	return
}

func outBareReturnNamedDirect() (s any, err error) {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	s = store
	return
}

func outPackageVar() error {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	kept = store
	return err
}

func outPackageVarThroughAlias() error {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	s := store
	kept = s
	return err
}

func outThroughPointer(p **db.PostgresStore) error {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	*p = store
	return err
}

func outThroughMapIndex() error {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	byName["x"] = store
	return err
}

func outClosureBareReturn() func() (holder, error) {
	store, _ := db.NewPostgresStore(ctx, dsn, logger)
	return func() (h holder, err error) {
		h = holder{st: store}
		return
	}
}

func keepReceiverAndArgument() error {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	defer store.Close()
	return runX(ctx, store)
}

func keepBareReturnOfAnotherResult() (n int, err error) {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	h := holder{st: store}
	n = len(h.String())
	return
}

func keepLocalShadowOfPackageVar() error {
	store, err := db.NewPostgresStore(ctx, dsn, logger)
	var kept *db.PostgresStore
	kept = store
	kept.Close()
	return err
}
`

// N1 (the narrow check of 0.29.300): storeHandedOut read a return's
// results, a field assignment and the signature, and missed three more
// ways a store leaves the function that opened it: a bare return of a
// named result that holds it (a struct among them), an assignment to a
// package-level variable, and an assignment through a pointer or into a
// map.
func TestStoreHandedOutFindsEveryWayOut(t *testing.T) {
	files := map[string]string{"synthetic.go": storeHandedOutSource}
	got := storeHandedOut(t, "synthetic.go", storeHandedOutSource, readStoreShapes(t, files))
	for _, name := range []string{"outResultType", "outField", "outBareReturnNamedAlias", "outBareReturnNamedDirect",
		"outPackageVar", "outPackageVarThroughAlias", "outThroughPointer", "outThroughMapIndex", "outClosureBareReturn"} {
		if !got[name] {
			t.Errorf("%s hands the store it opens out, and storeHandedOut did not find it", name)
		}
	}
	for _, name := range []string{"keepReceiverAndArgument", "keepBareReturnOfAnotherResult", "keepLocalShadowOfPackageVar"} {
		if got[name] {
			t.Errorf("%s keeps the store it opens, and storeHandedOut says it hands it out", name)
		}
	}
}

// N2: a call nested as another call's first argument (wrap(runX(...))) is
// followed. The call pattern consumed the byte before a name, and the "("
// of the outer call was that byte for the inner one, so it read wrap and
// never runX.
func TestReachedBodiesFollowsANestedCall(t *testing.T) {
	bodies := map[string]string{
		"exempt": "\treturn wrap(runX(ctx, store))\n",
		"wrap":   "\treturn err\n",
		"runX":   "\treturn addOneRepo(ctx, store, url)\n",
		"method": "\treturn nil\n",
		"first":  "\tx.method(other(1))\n",
		"other":  "\treturn 1\n",
	}
	reached := reachedBodies("exempt", bodies, map[string]bool{})
	for _, want := range []string{"exempt", "wrap", "runX"} {
		if _, ok := reached[want]; !ok {
			t.Errorf("reachedBodies(exempt) did not reach %s: got %v", want, keysOf(reached))
		}
	}
	reached = reachedBodies("first", bodies, map[string]bool{"method": true})
	for _, want := range []string{"method", "other"} {
		if _, ok := reached[want]; !ok {
			t.Errorf("reachedBodies(first) did not reach %s: got %v", want, keysOf(reached))
		}
	}
	// A method call is followed only to a method the package declares.
	if _, ok := reachedBodies("first", bodies, map[string]bool{})["method"]; ok {
		t.Error("reachedBodies followed .method( to a function of that name the package does not declare as a method")
	}
}

func keysOf(m map[string]string) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
