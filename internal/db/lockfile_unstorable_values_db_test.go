// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/jackc/pgx/v5/pgconn"
)

// A lockfile can hold a value PostgreSQL cannot store as text: the JSON
// escape of a zero byte decodes to a zero byte, and a package-lock.json may
// write one in a version. The snapshot's INSERT was then refused ("invalid
// byte sequence for encoding UTF8: 0x00", SQLSTATE 22021), the whole replace
// rolled back, and the repository's lockfile snapshot was never replaced
// again, at every analysis, although its other rows were fine.
//
// A package row or an edge that holds a value the database refuses (a zero
// byte, or bytes that are not UTF-8) in any of its text fields is not stored,
// it is never repaired, and the replace says how many rows it withheld. Every
// other row is stored, one with another control character included: the
// database takes it, 0.30.3 stored it, and so does this.
func TestALockfileSnapshotWithholdsRowsTheDatabaseCannotStore(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	ctx := context.Background()
	var logged bytes.Buffer
	store, err := NewPostgresStore(ctx, dsn, slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelInfo})))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(store.Close)
	repoID, _, _ := pathsRepo(t, store, "lock-unstorable",
		"aveloxis_data.repo_lockfile_edges", "aveloxis_data.repo_lockfile_packages",
		"aveloxis_data.repo_lockfiles", "aveloxis_data.repo_dependency_coverage")

	const path = "package-lock.json"
	pkg := func(name, version, scope, namespace string) *model.RepoLockfilePackage {
		return &model.RepoLockfilePackage{Ecosystem: "npm", PackageName: name, ResolvedVersion: version,
			LockfilePath: path, Direct: true, Scope: scope, Namespace: namespace}
	}
	edge := func(parent, parentVersion, child, constraint string) *RepoLockfileEdge {
		return &RepoLockfileEdge{Ecosystem: "npm", LockfilePath: path, ParentName: parent,
			ParentVersion: parentVersion, ChildName: child, ChildConstraint: constraint}
	}
	snapshot := LockfileRows{
		Inventory: []*RepoLockfileInfo{{Ecosystem: "npm", LockfilePath: path, LockfileKind: "package-lock.json", EntryCount: 6, DirectCount: 6}},
		Packages: []*model.RepoLockfilePackage{
			pkg("zz-good", "1.0.0", "runtime", ""),
			pkg("zz-zero-version", "1.0\x00.0", "runtime", ""),
			pkg("zz-zero\x00name", "1.0.0", "runtime", ""),
			pkg("zz-not-utf8", "1.0.\xff", "runtime", ""),
			pkg("zz-control", "1.0.0\x07", "runtime", ""), // stored: the database takes it
			pkg("zz-namespace", "1.0.0", "runtime", "ns\x00"),
			pkg("zz-also-good", "2.0.0", "dev", ""),
		},
		Edges: []*RepoLockfileEdge{
			edge("zz-good", "1.0.0", "zz-also-good", "^2.0.0"),
			edge("zz-good", "1.0.0", "zz-tab-range", "^1\x0b"), // stored: the database takes it
			edge("zz-good", "1.0.0", "zz-child", "^1\x00"),
			edge("zz-good", "1.0\x00.0", "zz-child2", "^1"),
			edge("zz-go\x00od", "1.0.0", "zz-child3", "^1"),
			edge("zz-good", "1.0.0", "zz-chi\x00ld4", "^1"),
		},
	}
	// The transaction runs TWICE: the first hand-over ends in an injected
	// serialization failure after its rows were queued, and the rows are
	// handed over again. The counts are those of the run that committed,
	// not of both.
	calls := 0
	logged.Reset()
	err = store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(LockfileRows) error) error {
		calls++
		if err := write(snapshot); err != nil {
			return err
		}
		if calls == 1 {
			return &pgconn.PgError{Code: "40001", Message: "could not serialize access (injected)"}
		}
		return nil
	}, nil, nil)
	if err != nil {
		t.Fatalf("the replace was refused: %v. One value the database cannot store loses the whole snapshot of the repository, at every analysis", err)
	}

	var packages []string
	rows, err := store.pool.Query(ctx, `SELECT package_name || '@' || resolved_version FROM aveloxis_data.repo_lockfile_packages WHERE repo_id = $1 ORDER BY 1`, repoID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		packages = append(packages, s)
	}
	rows.Close()
	if calls != 2 {
		t.Fatalf("the rows were handed over %d times, want 2: the retry this test rests on did not happen", calls)
	}
	if got, want := strings.Join(packages, " "), "zz-also-good@2.0.0 zz-control@1.0.0\a zz-good@1.0.0"; got != want {
		t.Errorf("stored packages: %q, want %q: a row with a value that cannot be stored is withheld whole, never cleaned, and the others are stored", got, want)
	}
	var edges []string
	rows, err = store.pool.Query(ctx, `SELECT parent_name || '>' || child_name FROM aveloxis_data.repo_lockfile_edges WHERE repo_id = $1 ORDER BY 1`, repoID)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var s string
		if err := rows.Scan(&s); err != nil {
			t.Fatal(err)
		}
		edges = append(edges, s)
	}
	rows.Close()
	if got, want := strings.Join(edges, " "), "zz-good>zz-also-good zz-good>zz-tab-range"; got != want {
		t.Errorf("stored edges: %q, want %q", got, want)
	}
	var inventory int
	if err := store.pool.QueryRow(ctx, `SELECT COUNT(*) FROM aveloxis_data.repo_lockfiles WHERE repo_id = $1`, repoID).Scan(&inventory); err != nil || inventory != 1 {
		t.Errorf("the lockfile's inventory row: %d (err %v), want 1", inventory, err)
	}

	// One WARN for the replace, with the counts of what was withheld, however
	// many times the transaction ran.
	out := logged.String()
	if n := strings.Count(out, "lockfile snapshot: rows that hold a value the database cannot store were withheld"); n != 1 {
		t.Fatalf("the WARN was logged %d times, want once (rows handed over %d times):\n%s", n, calls, out)
	}
	for _, want := range []string{`"level":"WARN"`, `"packages_withheld":4`, `"edges_withheld":4`, `"sample_lockfile":"package-lock.json"`} {
		if !strings.Contains(out, want) {
			t.Errorf("the WARN lacks %s:\n%s", want, out)
		}
	}

	// A replace that FAILS says nothing of rows withheld: the line ends in
	// "every other row of the snapshot is stored", and nothing was.
	logged.Reset()
	failedHandOver := errors.New("the hand-over failed")
	err = store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(LockfileRows) error) error {
		if err := write(snapshot); err != nil {
			return err
		}
		return failedHandOver
	}, nil, nil)
	if !errors.Is(err, failedHandOver) {
		t.Fatalf("a replace whose hand-over failed returned %v, want that failure", err)
	}
	if strings.Contains(logged.String(), "were withheld") {
		t.Errorf("a replace that failed logged the WARN of rows withheld:\n%s", logged.String())
	}

	// A snapshot with nothing to withhold says nothing.
	logged.Reset()
	clean := LockfileRows{Inventory: snapshot.Inventory,
		Packages: []*model.RepoLockfilePackage{pkg("zz-good", "1.0.0", "runtime", "")}}
	if err := store.ReplaceRepoLockfileSnapshotFrom(ctx, repoID, func(write func(LockfileRows) error) error { return write(clean) }, nil, nil); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(logged.String(), "were withheld") {
		t.Errorf("a snapshot with nothing withheld logged the WARN:\n%s", logged.String())
	}
}
