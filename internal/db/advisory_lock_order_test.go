// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"

	pgparser "github.com/wasilibs/go-pgquery/parser"

	"github.com/aveloxis/aveloxis/internal/srctest"
	"github.com/aveloxis/aveloxis/internal/srctest/sqlscan"
)

// advisoryLockedInByteOrder is the text of a lock statement's tail in the
// byte-order shape: the pin on the named lock constants below. The census
// itself reads parse trees (advisoryLockJudge).
var advisoryLockedInByteOrder = regexp.MustCompile(`(?i)\bORDER\s+BY\s+(?:\w+\.)?vuln_id\s+COLLATE\s+"C"\s+FOR\s+NO\s+KEY\s+UPDATE\b`)

// advisoryLockGuardDirs are the other packages that run SQL, with the least
// number of non-test files each must have. The census does not type-check
// them (V5-2, round 5: three quarters of its time went to six packages
// with no advisory SQL); advisoryTextGuard reads their literals.
var advisoryLockGuardDirs = map[string]int{
	"internal/testdb": 1, "internal/testdb/writejudge": 1, "cmd/aveloxis": 30,
	"internal/api": 20, "internal/collector": 40, "internal/scheduler": 15,
}

// advisoryTextGuardExceptions are the declarations outside the store whose
// literal names advisories with a write, by "file decl", each with why it
// stands. The guard also requires that no non-test file it or the census
// reads refers to an excepted declaration: the reason is that only tests
// run it.
var advisoryTextGuardExceptions = map[string]string{
	"internal/testdb/findings.go WithSeededAdvisories": "a test fixture's wrapper: its multi-row upsert of seeded advisories runs only in tests, each in its own database",
}

// advisoryLockRunners are the functions that run an UPDATE handed to them
// over advisories they lock first (by the callee as written at the call).
// Each one's own body is pinned in TestEveryAdvisoryLockStatementLocksInByteOrder.
var advisoryLockRunners = map[string]bool{"s.updateLockedAdvisories": true}

// advisoryLockedByCallers are the functions whose multi-row write runs over
// advisories their callers locked: every caller is pinned in
// TestEveryAdvisoryLockStatementLocksInByteOrder (a lock before the call,
// or one identifier handed in).
var advisoryLockedByCallers = map[string]bool{"recomputeAdvisoryFacts": true}

// Every statement that locks advisory rows locks them FOR NO KEY UPDATE and,
// when it locks several, in byte order (V3-1 and V3-2, round 3 of the
// chunk-2 review; the deadlock is TestAdvisoryLockersLockInTheWritersOrder),
// and every statement that writes several advisories runs after such a lock
// of its rows (V4-F1, round 4; TestAdvisoryMultiRowWritersLockInTheWritersOrder).
// FOR NO KEY UPDATE: a plain FOR UPDATE would block every finding batch's
// foreign-key check on the row. COLLATE "C": a plain ORDER BY vuln_id is the
// database's collation, which is not the writers' order. The precedent is
// the contributors' batch lock (contributor_activity_store.go).
//
// The census reads PostgreSQL's parse tree of each statement whole (V4-F2,
// round 4: a pattern over each backtick literal passed a join ordered by
// another alias, a CTE with the shape somewhere else in it, a lock split
// over two concatenated constants, the one-row shape inside a subquery, and
// any multi-row UPDATE), including the statements the store's registered
// builders give when run (V5-1, round 5). advisoryLockCensus says what it
// judges.
func TestEveryAdvisoryLockStatementLocksInByteOrder(t *testing.T) {
	// The store's files, their SQL arguments and the statements of them are
	// the policy tests' one reading (columnWriteStore, made once; V6-2).
	store := columnWriteStore(t)
	srctest.MinCount(t, "non-test .go files in internal/db", len(store.files), 100)
	others := map[string]map[string]string{}
	for dir, min := range advisoryLockGuardDirs {
		// comments-kept: go/parser reads them, and a comment is no literal.
		others[dir] = srctest.PackageFiles(t, dir, min)
	}
	res := advisoryLockCensus(t, advisoryLockReading{files: store.files, args: store.args, stmts: store.rep.Statements, others: others, exceptions: advisoryTextGuardExceptions})
	for _, p := range res.problems {
		t.Error(p)
	}
	// The statements known today: the rescore's, a load's derivation's, the
	// one the digest fill, the likely reset, the two clears and the finding
	// writer share, and the advisory write's read of its one row; the
	// multi-row writes: the rescore, the derivation (in recomputeAdvisoryFacts
	// and in the finding writer), the digest fill, the likely reset and the
	// two clears. A count that falls means the census stopped reading them.
	t.Logf("the census read %d statements that lock advisories and %d that write several", res.locks, res.multiWrites)
	srctest.MinCount(t, "statements that lock advisories", res.locks, 4)
	srctest.MinCount(t, "statements that write several advisories", res.multiWrites, 7)

	for name, sql := range map[string]string{
		"lockRescoreTargetsSQL":        lockRescoreTargetsSQL,
		"lockAdvisoriesOfSourceIDsSQL": lockAdvisoriesOfSourceIDsSQL,
		"lockAdvisoriesOfIDsSQL":       lockAdvisoriesOfIDsSQL,
	} {
		if !advisoryLockedInByteOrder.MatchString(sql) {
			t.Errorf("%s must end ORDER BY vuln_id COLLATE \"C\" FOR NO KEY UPDATE (the writers' order; never a plain FOR UPDATE)", name)
		}
		if j := advisoryLockJudge(sql); j.err != nil || len(j.problems) > 0 || j.locks != 1 {
			t.Errorf("%s: the census reads %d advisory locks, problems %v, error %v", name, j.locks, j.problems, j.err)
		}
	}
	if j := advisoryLockJudge(readAdvisoryForWriteSQL); j.err != nil || len(j.problems) > 0 || j.locks != 1 {
		t.Errorf("readAdvisoryForWriteSQL must lock its one advisory FOR NO KEY UPDATE: %v %v", j.problems, j.err)
	}

	// The writers' order is Go's string order, which is the bytes': the
	// order the statements above lock in.
	if up := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", "func (s *PostgresStore) UpsertAdvisories(")); !strings.Contains(up, "sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].VulnID < sorted[j].VulnID })") {
		t.Error("UpsertAdvisories must write its records in Go's string order of the identifier (byte order, the lockers' COLLATE \"C\")")
	}

	// Each locker runs its lock, as a statement of its own, before the
	// statement that writes the rows it locked; each runner, before the
	// write handed to it.
	for _, c := range []struct{ fn, lock, write string }{
		{"func (s *PostgresStore) UpdateCVSSScoreForVector(", "tx.Query(ctx, lockRescoreTargetsSQL,", "rescoreAdvisoriesSQL"},
		{"func recomputeFactsOfSourceIDs(", "tx.Query(ctx, lockAdvisoriesOfSourceIDsSQL,", "recomputeAdvisoryFacts("},
		{"func (s *PostgresStore) fillAdvisoryAssertionsDigests(", "tx.Exec(ctx, lockAdvisoriesOfIDsSQL,", "fillAdvisoryAssertionsDigestSQL"},
		{"func (s *PostgresStore) SetLikelyBand(", "tx.Query(ctx, lockAdvisoriesOfIDsSQL,", "resetLikelyFactsSQL"},
		{"func (s *PostgresStore) updateLockedAdvisories(", "tx.Exec(ctx, lockAdvisoriesOfIDsSQL, ids)", "tx.Exec(ctx, write, ids)"},
		{"func (s *PostgresStore) InsertVulnerabilityBatch(", "batch.Queue(lockAdvisoriesOfIDsSQL, create)", "batch.Queue(recomputeAdvisoryFactsSQL, create)"},
	} {
		body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/db", c.fn))
		l, w := strings.Index(body, c.lock), strings.Index(body, c.write)
		if l < 0 || w < 0 || l > w {
			t.Errorf("%s must run %s before %s (lock at %d, write at %d)", c.fn, c.lock, c.write, l, w)
		}
	}

	// Every call of a function whose callers lock (advisoryLockedByCallers)
	// the census pairs with a lock before it, or it hands one identifier
	// (TestAdvisoryLockCensusPairsTheCallersDoor): the load's derivation
	// and the advisory write's two.
	srctest.MinCount(t, "calls of the functions whose callers lock", res.doorCalls, 3)
}

// The store is read once per process, and the census reads that reading
// (V6-2, round 6 of the chunk-2 review: each of the census and the policy
// tests read it again, and the census's time in the race suite went from
// 3 s to 9 s). Each caller is handed its own copy of the slices.
func TestTheStoreIsReadOnce(t *testing.T) {
	rep := columnWriteReading(t)
	store := columnWriteStore(t)
	again := columnWriteReading(t)
	if runs := columnWriteReadingAt(t).runs; runs != 1 {
		t.Errorf("the store was read %d times; want once", runs)
	}
	if len(rep.Statements) == 0 || len(store.rep.Statements) != len(rep.Statements) || len(again.Statements) != len(rep.Statements) {
		t.Fatalf("the readings differ: %d, %d and %d statements", len(rep.Statements), len(store.rep.Statements), len(again.Statements))
	}
	if len(store.args) == 0 || len(store.files) < 100 {
		t.Errorf("the census's reading: %d SQL arguments of %d files", len(store.args), len(store.files))
	}
	if &rep.Statements[0] == &again.Statements[0] || &rep.Statements[0] == &store.rep.Statements[0] {
		t.Error("two callers were handed one slice of statements: an append by one would change the other's")
	}
}

// plantCensus runs the census over one planted store file, with the
// registrations given (sites; none: a statement the plant builds is not
// executed, as an unregistered builder of the store is not).
func plantCensus(t *testing.T, src string, sites ...sqlscan.Site) advisoryLockCensusResult {
	t.Helper()
	files := map[string]string{"internal/db/zz_plant.go": "package db\n\nimport (\n\t\"context\"\n\n\t\"github.com/jackc/pgx/v5\"\n)\n\n" + src}
	args, err := sqlscan.StrictArguments(srctest.Root(t), files, sqlscan.Env{})
	if err != nil {
		t.Fatal(err)
	}
	return advisoryLockCensus(t, advisoryLockReading{files: files, args: args, stmts: sqlscan.CheckSites(args, sites, nil, nil).Statements})
}

// A builder's call is judged by the statements its registration gives when
// run (V5-1, round 5): the P1 builder registered over its whole domain is
// refused for its write, and a registered builder's lock covers the write
// after it.
func TestAdvisoryLockCensusJudgesExecutedBuilders(t *testing.T) {
	const (
		clearGone = "UPDATE aveloxis_data.advisories SET not_found_at = NULL WHERE vuln_id = ANY($1::text[])"
		clearFail = "UPDATE aveloxis_data.advisories SET fetch_failures = 0 WHERE vuln_id = ANY($1::text[])"
		lockIDs   = `SELECT l.vuln_id FROM aveloxis_data.advisories l WHERE l.vuln_id = ANY($1::text[]) ORDER BY l.vuln_id COLLATE "C" FOR NO KEY UPDATE`
	)
	site := func(decl, builder string, run func(bool) string) sqlscan.Site {
		return sqlscan.Site{Decl: decl, Ordinal: 1, Builder: builder, Tuples: [][]string{{"true"}, {"false"}}, Domain: "a bool", Reason: "a plant",
			Run: func(in []string) (string, error) { return run(in[0] == "true"), nil }}
	}
	res := plantCensus(t, `
func plantSQL(gone bool) string {
	if gone {
		return `+"`"+clearGone+"`"+`
	}
	return `+"`"+clearFail+"`"+`
}

func plant(ctx context.Context, tx pgx.Tx, ids []string, gone bool) error {
	_, err := tx.Exec(ctx, plantSQL(gone), ids)
	return err
}`, site("plant", "plantSQL", func(gone bool) string {
		if gone {
			return clearGone
		}
		return clearFail
	}))
	if len(res.problems) != 1 || !strings.Contains(res.problems[0], "): UPDATE of several advisories with no byte-order lock") || res.multiWrites != 1 {
		t.Errorf("the P1 builder, run: problems %v, %d multi-row writes; want its two UPDATEs refused, counted once", res.problems, res.multiWrites)
	}

	res = plantCensus(t, `
func lockSQL(ordered bool) string {
	if ordered {
		return `+"`"+lockIDs+"`"+`
	}
	return `+"`"+lockIDs+"`"+`
}

func plant(ctx context.Context, tx pgx.Tx, ids []string, ordered bool) error {
	if _, err := tx.Exec(ctx, lockSQL(ordered), ids); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `+"`"+clearGone+"`"+`, ids)
	return err
}`, site("plant", "lockSQL", func(bool) string { return lockIDs }))
	if len(res.problems) != 0 || res.locks != 1 || res.multiWrites != 1 {
		t.Errorf("a registered builder's lock before the write: problems %v, %d locks, %d multi-row writes; want none, 1, 1", res.problems, res.locks, res.multiWrites)
	}

	// A builder that gives a lock for one input and a read for the other
	// locks nothing for certain.
	res = plantCensus(t, `
func lockSQL(ordered bool) string {
	if ordered {
		return `+"`"+lockIDs+"`"+`
	}
	return `+"`SELECT 1`"+`
}

func plant(ctx context.Context, tx pgx.Tx, ids []string, ordered bool) error {
	if _, err := tx.Exec(ctx, lockSQL(ordered), ids); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `+"`"+clearGone+"`"+`, ids)
	return err
}`, site("plant", "lockSQL", func(ordered bool) string {
		if ordered {
			return lockIDs
		}
		return "SELECT 1"
	}))
	if len(res.problems) != 1 || !strings.Contains(res.problems[0], "no byte-order lock of them before it") {
		t.Errorf("a builder that locks for one input only: problems %v; want the write refused", res.problems)
	}
}

// The census refuses each shape round 4 of the chunk-2 review planted past
// the pattern it replaced (V4-F2), and those round 5 planted past the
// rebuilt census (V5-1), read from Go source as the census reads the store;
// a correct locker and its write pass, in each shape the store uses.
func TestAdvisoryLockCensusRefusesThePlants(t *testing.T) {
	run := func(src string) advisoryLockCensusResult { return plantCensus(t, src) }
	// The store's other two pairings: the write handed what the lock
	// returned (the likely reset), and the lock's arguments among more
	// (the rescore); and a batch that queues both (the finding writer).
	for name, src := range map[string]string{
		"the rows the lock returned": `
func good(ctx context.Context, pool interface{ Begin(context.Context) (pgx.Tx, error) }, walked []string) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	rows, err := tx.Query(ctx, ` + "`SELECT l.vuln_id FROM aveloxis_data.advisories l WHERE l.vuln_id = ANY($1::text[]) ORDER BY l.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, walked)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids); err != nil {
		return err
	}
	return tx.Commit(ctx)
}`,
		"the lock's arguments among the write's": `
func good(ctx context.Context, tx pgx.Tx, vector string, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.cvss_vector = $1 ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, vector); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE cvss_vector = $1 AND vuln_id = ANY($2::text[])`" + `, vector, ids)
	return err
}`,
		"one batch": `
func good(ctx context.Context, tx pgx.Tx, create []string) error {
	batch := &pgx.Batch{}
	batch.Queue(` + "`SELECT l.vuln_id FROM aveloxis_data.advisories l WHERE l.vuln_id = ANY($1::text[]) ORDER BY l.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, create)
	batch.Queue(` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, create)
	return tx.SendBatch(ctx, batch).Close()
}`,
		// Round 6 (V6-3): a lock that fails rather than waits holds every
		// row it names or none; one that passes over rows, or locks some,
		// covers the rows it returned, which the write is handed.
		"a byte-order lock NOWAIT": `
func good(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE NOWAIT`" + `, ids); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"a claim SKIP LOCKED under a LIMIT, the write handed the rows it returned": `
func good(ctx context.Context, tx pgx.Tx, ids []string) error {
	rows, err := tx.Query(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" LIMIT 100 FOR NO KEY UPDATE SKIP LOCKED`" + `, ids)
	if err != nil {
		return err
	}
	claimed, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, claimed)
	return err
}`,
		// Round 6 (V6-4): a lock handed only the context covers a write
		// through the rows it returned.
		"a lock handed only the context, the write handed the rows it returned": `
func good(ctx context.Context, tx pgx.Tx) error {
	rows, err := tx.Query(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.source = 'osv' ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `)
	if err != nil {
		return err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
	} {
		if res := run(src); len(res.problems) != 0 || res.locks != 1 || res.multiWrites != 1 {
			t.Errorf("the control %q: problems %v, %d locks, %d multi-row writes; want none, 1, 1", name, res.problems, res.locks, res.multiWrites)
		}
	}
	control := run(`
const goodLockSQL = ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `
const goodWriteSQL = ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `
const goodOneSQL = ` + "`SELECT 1 FROM aveloxis_data.advisories WHERE vuln_id = $1 FOR NO KEY UPDATE`" + `

func good(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, goodOneSQL, ids[0]); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, goodLockSQL, ids); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, goodWriteSQL, ids)
	return err
}
`)
	if len(control.problems) != 0 || control.locks != 2 || control.multiWrites != 1 {
		t.Fatalf("the control: problems %v, %d locks, %d multi-row writes; want none, 2, 1", control.problems, control.locks, control.multiWrites)
	}
	for name, src := range map[string]string{
		"A: a join ordered by another alias": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a JOIN aveloxis_data.advisory_aliases b ON b.vuln_id = a.vuln_id WHERE a.vuln_id = ANY($1::text[]) ORDER BY b.vuln_id COLLATE \"C\" FOR NO KEY UPDATE OF a`" + `, ids)
	return err
}`,
		"B: a CTE with the shape, the lock elsewhere": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`WITH w AS (SELECT x.vuln_id FROM aveloxis_data.advisory_aliases x ORDER BY x.vuln_id COLLATE \"C\" FOR NO KEY UPDATE) SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id IN (SELECT vuln_id FROM w) FOR NO KEY UPDATE OF a`" + `, ids)
	return err
}`,
		"C: a lock split over two concatenated constants": `
const plantTail = ` + "`FOR NO KEY UPDATE`" + `
const plantSQL = ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id `" + ` + plantTail

func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, plantSQL, ids)
	return err
}`,
		"D: the one-row shape inside a subquery": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`SELECT b.vuln_id FROM aveloxis_data.advisories b WHERE b.vuln_id = ANY($2::text[]) AND EXISTS (SELECT 1 FROM aveloxis_data.advisories a WHERE vuln_id = $1 FOR NO KEY UPDATE) FOR NO KEY UPDATE OF b`" + `, ids[0], ids)
	return err
}`,
		"E: a multi-row UPDATE with no lock before it": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET not_found_at = NULL WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"F: a multi-row DELETE with no lock before it": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`DELETE FROM aveloxis_data.advisories WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"G: a plain FOR UPDATE in byte order": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR UPDATE`" + `, ids)
	return err
}`,
		"H: a multi-row upsert": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`INSERT INTO aveloxis_data.advisories (vuln_id) SELECT unnest($1::text[]) ON CONFLICT (vuln_id) DO UPDATE SET updated_at = NOW()`" + `, ids)
	return err
}`,
		"I: a lock clause in a literal that names no table, built where the census cannot read it whole": `
const plantTail = ` + "`FOR NO KEY UPDATE`" + `

func plant(ctx context.Context, tx pgx.Tx, ids []string, from string) error {
	_, err := tx.Exec(ctx, from+plantTail, ids)
	return err
}`,
		"J: a multi-row UPDATE after a lock of one row only": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT 1 FROM aveloxis_data.advisories WHERE vuln_id = $1 FOR NO KEY UPDATE`" + `, ids[0]); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"K: a multi-row UPDATE before its lock": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, ids)
	return err
}`,
		"L: two locks in one statement, each of a good shape": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($2::text[]) AND EXISTS (SELECT 1 FROM aveloxis_data.advisories x WHERE x.vuln_id = $1 FOR NO KEY UPDATE) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE OF a`" + `, ids[0], ids)
	return err
}`,
		"M: advisories locked in byte order together with another table": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a JOIN aveloxis_data.advisory_aliases b ON b.vuln_id = a.vuln_id WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, ids)
	return err
}`,
		// Round 5 (V5-1): the census judged a builder's call only by the
		// constants written in the call, and paired a write with any lock
		// before it in its function.
		"P1: a builder of the package returning a multi-row UPDATE": `
func plantSQL(gone bool) string {
	if gone {
		return ` + "`UPDATE aveloxis_data.advisories SET not_found_at = NULL WHERE vuln_id = ANY($1::text[])`" + `
	}
	return ` + "`UPDATE aveloxis_data.advisories SET fetch_failures = 0 WHERE vuln_id = ANY($1::text[])`" + `
}

func plant(ctx context.Context, tx pgx.Tx, ids []string, gone bool) error {
	_, err := tx.Exec(ctx, plantSQL(gone), ids)
	return err
}`,
		"P3: a builder whose lock is FOR UPDATE with no order, split over two constants": `
const plantTail = ` + "`FOR UPDATE`" + `

func plantSQL(n bool) string {
	if n {
		return ` + "`SELECT vuln_id FROM aveloxis_data.advisories WHERE vuln_id = ANY($1::text[]) `" + ` + plantTail
	}
	return ` + "`SELECT 1`" + `
}

func plant(ctx context.Context, tx pgx.Tx, ids []string, n bool) error {
	_, err := tx.Exec(ctx, plantSQL(n), ids)
	return err
}`,
		"P4: a byte-order lock of one identifier, then a multi-row UPDATE of all": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, ids[:1]); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"P5: the lock in one transaction, the multi-row UPDATE in another": `
func plant(ctx context.Context, pool interface{ Begin(context.Context) (pgx.Tx, error) }, ids []string) error {
	tx1, _ := pool.Begin(ctx)
	if _, err := tx1.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, ids); err != nil {
		return err
	}
	_ = tx1.Commit(ctx)
	tx2, _ := pool.Begin(ctx)
	_, err := tx2.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		// Each rule the round-5 plants needed, on its own.
		"P1b: an unread builder on the line of a constant": `
func plantSQL(gone bool) string {
	if gone {
		return ` + "`UPDATE aveloxis_data.advisories SET not_found_at = NULL WHERE vuln_id = ANY($1::text[])`" + `
	}
	return ` + "`SELECT 1`" + `
}

func plant(ctx context.Context, tx pgx.Tx, ids []string, gone bool) error {
	_, err := tx.Exec(ctx, plantSQL(gone), ids); _, _ = tx.Exec(ctx, ` + "`SELECT 2`" + `)
	return err
}`,
		"P3b: a lock tail in a literal no statement read whole holds": `
var plantTail = ` + "`FOR UPDATE`" + `

func plant(ctx context.Context, tx pgx.Tx) (string, error) {
	_, err := tx.Exec(ctx, ` + "`SELECT 1`" + `)
	return plantTail, err
}`,
		"P5b: the lock and the write each run on a connection, each in a transaction of its own": `
func plant(ctx context.Context, pool *pgx.Conn, ids []string) error {
	if _, err := pool.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, ids); err != nil {
		return err
	}
	_, err := pool.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"P5c: the batch sent between the lock and the write": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	batch := &pgx.Batch{}
	batch.Queue(` + "`SELECT l.vuln_id FROM aveloxis_data.advisories l WHERE l.vuln_id = ANY($1::text[]) ORDER BY l.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, ids)
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return err
	}
	batch.Queue(` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return tx.SendBatch(ctx, batch).Close()
}`,
		"P5e: the lock in one open transaction, the write in another": `
func plant(ctx context.Context, pool interface{ Begin(context.Context) (pgx.Tx, error) }, ids []string) error {
	tx1, _ := pool.Begin(ctx)
	tx2, _ := pool.Begin(ctx)
	if _, err := tx1.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, ids); err != nil {
		return err
	}
	_, err := tx2.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		// Round 6 (V6-3, V6-4): a lock that passes over rows, or locks
		// some of them, holds fewer than its write changes; a lock handed
		// nothing but the context names no rows the write is shown to
		// write.
		"V6-3 E1: a byte-order lock SKIP LOCKED": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE SKIP LOCKED`" + `, ids); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"V6-3 E1b: a byte-order lock under a LIMIT": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" LIMIT 1 FOR NO KEY UPDATE`" + `, ids); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"V6-3 E1c: a byte-order lock past an OFFSET": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" OFFSET 1 FOR NO KEY UPDATE`" + `, ids); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"V6-4 E7: a lock handed only the context, a write handed only the context": `
func plant(ctx context.Context, tx pgx.Tx) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.source = 'osv' ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = NULL WHERE likely IS NOT NULL`" + `)
	return err
}`,
		"V6-4 E7b: a lock handed only the context, the write handed the rows": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.source = 'osv' ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"E20: the error beside the lock's rows made into the write's identifiers": `
func plant(ctx context.Context, tx pgx.Tx, walked, other []string) error {
	rows, err := tx.Query(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, walked)
	if err != nil {
		return err
	}
	rows.Close()
	ids, err := pick(other, err)
	_, err = tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}

func pick(other []string, _ error) ([]string, error) { return other, nil }`,
		"P5d: the transaction replaced between the lock and the write": `
func plant(ctx context.Context, pool interface{ Begin(context.Context) (pgx.Tx, error) }, ids []string) error {
	tx, _ := pool.Begin(ctx)
	if _, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.advisories a WHERE a.vuln_id = ANY($1::text[]) ORDER BY a.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`" + `, ids); err != nil {
		return err
	}
	tx, _ = pool.Begin(ctx)
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
	} {
		t.Run(name, func(t *testing.T) {
			if res := run(src); len(res.problems) == 0 {
				t.Errorf("the census passed the plant")
			} else {
				t.Logf("refused: %v", res.problems)
			}
		})
	}
}

// The packages outside the store are not type-checked (V5-2): a literal of
// theirs that names the advisories table with a write or a lock is refused
// wherever it stands, also where nothing runs it in the same expression
// (the builder shape of P1), and prose that names advisories passes.
func TestAdvisoryTextGuardRefusesTheOtherPackagesPlants(t *testing.T) {
	const head = "package main\n\nimport (\n\t\"context\"\n\n\t\"github.com/jackc/pgx/v5\"\n)\n\n"
	run := func(src string) advisoryLockCensusResult {
		return advisoryLockCensus(t, advisoryLockReading{others: map[string]map[string]string{"cmd/aveloxis": {"cmd/aveloxis/zz_plant.go": head + src}}})
	}
	control := run(`
const note = "Update the advisories by hand: no lock is taken FOR UPDATE here."

func plant(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, ` + "`SELECT count(*) FROM aveloxis_data.repo_deps_vulnerabilities`" + `)
	return err
}
`)
	if len(control.problems) != 0 {
		t.Fatalf("the control: %v", control.problems)
	}

	// An exception holds only while no non-test file refers to its
	// declaration, and only while it excepts a literal.
	const seeder = `
func seed(insert string) string {
	return insert + ` + "` INSERT INTO aveloxis_data.advisories (vuln_id) SELECT 1 ON CONFLICT (vuln_id) DO UPDATE SET source = 'x'`" + `
}
`
	excepted := func(src string, exceptions map[string]string) advisoryLockCensusResult {
		return advisoryLockCensus(t, advisoryLockReading{
			others:     map[string]map[string]string{"cmd/aveloxis": {"cmd/aveloxis/zz_plant.go": head + src}},
			exceptions: exceptions,
		})
	}
	only := map[string]string{"cmd/aveloxis/zz_plant.go seed": "run only by tests"}
	if res := excepted(seeder+"\nvar _ context.Context\nvar _ pgx.Tx\n", only); len(res.problems) != 0 {
		t.Errorf("an excepted declaration nothing refers to: %v", res.problems)
	}
	if res := excepted(seeder+`
func plant(ctx context.Context, tx pgx.Tx) error {
	_, err := tx.Exec(ctx, seed("SELECT 1"))
	return err
}`, only); len(res.problems) != 1 || !strings.Contains(res.problems[0], "refers to it") {
		t.Errorf("G3: an excepted declaration a non-test file calls: %v", res.problems)
	}
	if res := excepted(seeder+"\nvar _ context.Context\nvar _ pgx.Tx\n", map[string]string{"cmd/aveloxis/zz_plant.go seed": "run only by tests", "cmd/aveloxis/zz_plant.go gone": "stale"}); len(res.problems) != 1 || !strings.Contains(res.problems[0], "excepts no literal") {
		t.Errorf("G4: an exception that excepts nothing: %v", res.problems)
	}

	for name, src := range map[string]string{
		"G1: a builder in another package returning a multi-row UPDATE of advisories": `
func plantSQL(gone bool) string {
	if gone {
		return ` + "`UPDATE aveloxis_data.advisories SET not_found_at = NULL WHERE vuln_id = ANY($1::text[])`" + `
	}
	return ` + "`SELECT 1`" + `
}

func plant(ctx context.Context, tx pgx.Tx, ids []string, gone bool) error {
	_, err := tx.Exec(ctx, plantSQL(gone), ids)
	return err
}`,
		"G2: a lock of advisories in a double-quoted literal held in a variable": `
var plantSQL = func() string { return "SELECT vuln_id FROM advisories WHERE vuln_id = ANY($1) FOR UPDATE" }

func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, plantSQL(), ids)
	return err
}`,
		// Round 6 (V6-1): the table named with its schema quoted, and the
		// table after a comma in a FROM list.
		"T2: the schema and the table quoted": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`UPDATE \"aveloxis_data\".\"advisories\" SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"T3: the schema quoted, the table not": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`UPDATE \"aveloxis_data\".advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, ids)
	return err
}`,
		"T6: a lock over a comma join, the table unqualified": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.repo_deps_vulnerabilities r, advisories a WHERE a.vuln_id = r.vuln_id AND a.vuln_id = ANY($1::text[]) FOR UPDATE`" + `, ids)
	return err
}`,
		"T6b: a lock over a comma join, the table quoted": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) error {
	_, err := tx.Exec(ctx, ` + "`SELECT a.vuln_id FROM aveloxis_data.repo_deps_vulnerabilities r,\n\t\"advisories\" a WHERE a.vuln_id = r.vuln_id FOR UPDATE`" + `, ids)
	return err
}`,
	} {
		t.Run(name, func(t *testing.T) {
			if res := run(src); len(res.problems) == 0 {
				t.Errorf("the census passed the plant")
			} else {
				t.Logf("refused: %v", res.problems)
			}
		})
	}
}

// The door of the functions whose callers lock (advisoryLockedByCallers)
// is paired as a write is (V6-5, round 6 of the chunk-2 review): the lock
// before the call stands in its function, runs on the transaction the call
// is handed, and covers the identifiers the call is handed (by argument,
// or as rows the lock returned). It was judged by the text before the call,
// which a lock of other rows, a lock on another transaction, or the lock's
// name in a string satisfied.
func TestAdvisoryLockCensusPairsTheCallersDoor(t *testing.T) {
	const door = `
func recomputeAdvisoryFacts(ctx context.Context, tx pgx.Tx, vulnIDs []string, hold string) (int, error) {
	_, err := tx.Exec(ctx, ` + "`UPDATE aveloxis_data.advisories SET likely = TRUE WHERE vuln_id = ANY($1::text[])`" + `, vulnIDs)
	return 0, err
}
`
	const lock = "`SELECT l.vuln_id FROM aveloxis_data.advisories l WHERE l.vuln_id = ANY($1::text[]) ORDER BY l.vuln_id COLLATE \"C\" FOR NO KEY UPDATE`"
	for name, src := range map[string]string{
		"the rows the lock returned (a load's derivation)": `
func good(ctx context.Context, tx pgx.Tx, sourceIDs []string) (int, error) {
	rows, err := tx.Query(ctx, ` + lock + `, sourceIDs)
	if err != nil {
		return 0, err
	}
	vulnIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	return recomputeAdvisoryFacts(ctx, tx, vulnIDs, "")
}`,
		"the identifiers the lock was handed": `
func good(ctx context.Context, tx pgx.Tx, ids []string) (int, error) {
	if _, err := tx.Exec(ctx, ` + lock + `, ids); err != nil {
		return 0, err
	}
	return recomputeAdvisoryFacts(ctx, tx, ids, "")
}`,
		"one identifier": `
func good(ctx context.Context, tx pgx.Tx, id string) (int, error) {
	return recomputeAdvisoryFacts(ctx, tx, []string{id}, "")
}`,
	} {
		res := plantCensus(t, door+src)
		if len(res.problems) != 0 || res.doorCalls != 1 {
			t.Errorf("the control %q: problems %v, %d calls of the door; want none, 1", name, res.problems, res.doorCalls)
		}
	}
	for name, src := range map[string]string{
		"D1: a lock of one of the identifiers, the call over all": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) (int, error) {
	if _, err := tx.Exec(ctx, ` + lock + `, ids[:1]); err != nil {
		return 0, err
	}
	return recomputeAdvisoryFacts(ctx, tx, ids, "")
}`,
		"D2: the lock on one transaction, the call handed another": `
func plant(ctx context.Context, tx, tx2 pgx.Tx, ids []string) (int, error) {
	if _, err := tx.Exec(ctx, ` + lock + `, ids); err != nil {
		return 0, err
	}
	return recomputeAdvisoryFacts(ctx, tx2, ids, "")
}`,
		"D3: the lock's name in a string, no lock": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) (int, error) {
	_ = "lockAdvisoriesOfIDsSQL"
	return recomputeAdvisoryFacts(ctx, tx, ids, "")
}`,
		"D4: the transaction committed between the lock and the call": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) (int, error) {
	if _, err := tx.Exec(ctx, ` + lock + `, ids); err != nil {
		return 0, err
	}
	_ = tx.Commit(ctx)
	return recomputeAdvisoryFacts(ctx, tx, ids, "")
}`,
		"D5: the lock after the call": `
func plant(ctx context.Context, tx pgx.Tx, ids []string) (int, error) {
	n, err := recomputeAdvisoryFacts(ctx, tx, ids, "")
	if err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, ` + lock + `, ids)
	return n, err
}`,
		"D6: two identifiers written out": `
func plant(ctx context.Context, tx pgx.Tx, a, b string) (int, error) {
	return recomputeAdvisoryFacts(ctx, tx, []string{a, b}, "")
}`,
	} {
		t.Run(name, func(t *testing.T) {
			if res := plantCensus(t, door+src); len(res.problems) == 0 {
				t.Errorf("the census passed the plant")
			} else {
				t.Logf("refused: %v", res.problems)
			}
		})
	}
	// A door that is handed no transaction, or whose declaration the census
	// cannot find, is refused: the call cannot be paired.
	if res := plantCensus(t, `
func recomputeAdvisoryFacts(ctx context.Context, q any, vulnIDs []string) (int, error) {
	return 0, nil
}

func plant(ctx context.Context, tx pgx.Tx, ids []string) (int, error) {
	return recomputeAdvisoryFacts(ctx, tx, ids)
}`); len(res.problems) != 1 || !strings.Contains(res.problems[0], "recomputeAdvisoryFacts, whose callers lock the advisories it writes: it has no pgx.Tx parameter") {
		t.Errorf("a door with no pgx.Tx parameter: problems %v; want its call refused", res.problems)
	}
	if res := advisoryLockCensus(t, advisoryLockReading{files: map[string]string{"internal/db/zz_plant.go": `package db

func plant(ctx context.Context, tx pgx.Tx, ids []string) (int, error) {
	return recomputeAdvisoryFacts(ctx, tx, ids, "")
}`}}); len(res.problems) != 1 || !strings.Contains(res.problems[0], "recomputeAdvisoryFacts, whose callers lock the advisories it writes: the census finds no declaration of it") {
		t.Errorf("a door with no declaration in the files: problems %v; want its call refused", res.problems)
	}
	const twice = `
func recomputeAdvisoryFacts(ctx context.Context, tx pgx.Tx, vulnIDs []string) (int, error) {
	return 0, nil
}
`
	if res := advisoryLockCensus(t, advisoryLockReading{files: map[string]string{
		"internal/db/zz_plant.go": "package db\n" + twice + `
func plant(ctx context.Context, tx pgx.Tx, id string) (int, error) {
	return recomputeAdvisoryFacts(ctx, tx, []string{id})
}`,
		"internal/db/zz_plant2.go": "package db\n" + twice,
	}}); len(res.problems) != 1 || !strings.Contains(res.problems[0], "recomputeAdvisoryFacts, whose callers lock the advisories it writes: the files declare a function of its name more than once") {
		t.Errorf("a door declared twice: problems %v; want its call refused", res.problems)
	}
}

// advisoryLockCensusResult is what the census read.
type advisoryLockCensusResult struct {
	problems []string
	// locks: statements that lock advisories; multiWrites: statements
	// that write several advisories. Each counted once per call site.
	locks, multiWrites int
	// doorCalls: calls of the functions whose callers lock.
	doorCalls int
}

// advisoryLockReading is what the census reads: the store's non-test files
// (files), their SQL arguments (args, sqlscan.StrictArguments) and the
// statements the reading has for them (stmts: columnWriteReading's, which
// include those its registered builders gave when run); and the other
// packages' files (others, by directory), read by advisoryTextGuard with
// its exceptions.
type advisoryLockReading struct {
	files      map[string]string
	args       []sqlscan.StrictArg
	stmts      []sqlscan.Stmt
	others     map[string]map[string]string
	exceptions map[string]string
}

var (
	advisoryNamedRe = regexp.MustCompile(`(?i)\badvisories\b`)
	sqlLockClauseRe = regexp.MustCompile(`(?i)\bFOR\s+(?:NO\s+KEY\s+UPDATE|UPDATE|KEY\s+SHARE|SHARE)\b`)
	sqlRowWriteRe   = regexp.MustCompile(`(?i)\b(?:UPDATE|DELETE|MERGE|INSERT)\b`)
	sqlFromTableRe  = regexp.MustCompile(`(?i)\bFROM\s+["\w]`)
	// advisoriesTableRe: the advisories table named as SQL names a table:
	// qualified by its schema (either name quoted or not), after a word
	// that takes a table, after a comma (an item of a FROM list), or before
	// a column. The word in prose matches it only after a comma, and the
	// guard also asks the literal for a write or a locking clause. It does
	// not see a schema given by a verb (fmt's %s), the table named by
	// pgx.Identifier, or a name split over two literals
	// (TestNoPackageOutsideTheStoreWritesAProtectedColumnUnchecked refuses
	// the first two when they write).
	advisoriesTableRe = regexp.MustCompile(`(?i)\baveloxis_data"?\s*\.\s*"?advisories\b|\b(?:FROM|JOIN|UPDATE|INTO|USING|TABLE)\s+(?:ONLY\s+)?"?advisories\b|,\s*"?advisories\b|\badvisories"?\s*\.\s*"?[a-z_]`)
)

// advisoryLockCensus judges the advisory locks and writes of the store
// (internal/db) by PostgreSQL's parse tree of each statement whole
// (advisoryLockJudge), every statement the reading has for each SQL
// argument: a constant's or a pure call's text, and for an argument the
// reading could not read as text (a hole) the statements its registered
// builder gave when run (TestNoProtectedWriteGoesUnread registers them):
//
//   - every SELECT that locks advisories locks them FOR NO KEY UPDATE, is
//     the statement's one locking clause, locks that one table, and either
//     orders by that table's own vuln_id COLLATE "C" (alone) or names one
//     row (its own WHERE has vuln_id = $1);
//   - every UPDATE, DELETE, MERGE or INSERT ... ON CONFLICT DO UPDATE of
//     advisories that is not of one row (vuln_id = $1; one VALUES row)
//     runs after a byte-order lock of the rows it writes, a runner that
//     locks first (advisoryLockRunners), or in a function whose callers
//     lock (advisoryLockedByCallers). The lock is a statement of its own
//     before the write in the same function (every statement a hole's
//     builder gives must be such a lock for it to count), run on the same
//     transaction or batch as the write (a parameter of type pgx.Tx or
//     *pgx.Batch, a Begin's result, a new pgx.Batch), with no Commit,
//     Rollback, SendBatch or new value of it between; and the write is
//     handed a value made from the rows the lock returned, or every
//     argument the lock was handed after its text (the context is not
//     one), of which there is at least one. A lock that may hold fewer
//     rows than it names (SKIP LOCKED; a LIMIT or an OFFSET) covers only
//     through the rows it returned (lockPairing);
//   - every call of a function whose callers lock (advisoryLockedByCallers)
//     is paired the same way, on the transaction it is handed, unless it
//     is handed one identifier written out ([]string{x});
//   - a hole of which the reading has no statement is refused: nothing
//     about it was judged;
//   - over every backtick literal of the store, a piece with a locking
//     clause that names advisories, or that names no table at all (the
//     tail of a lock split over two literals), must stand inside a
//     statement judged whole above.
//
// What it does not see (its job is the store's real shapes, not every
// evasion; V6-3 to V6-5, round 6 of the chunk-2 review): the pairing is
// read from the Go syntax, so a transaction reached through another
// variable or a struct field, renewed inside a closure called between the
// lock and the write, or renewed through its address (renew(&tx)), is not
// followed, nor is an argument given another value between them; a
// ROLLBACK TO SAVEPOINT between them run as a statement is not read as
// ending the lock; "the same rows" is the same Go arguments, so a write
// whose predicate over them is another (vuln_id <> ALL($1) after a lock of
// vuln_id = ANY($1)) passes; control flow is not followed, so a lock in a
// branch, a deferred lock or a lock in a goroutine counts for a write after
// it in the source; a value is made from the rows the lock returned in one
// step (the first result of a call handed them). Two holes on one line of
// one function are each judged by all the statements of that line (a lock
// among them counts for neither); an open registration's statements are
// those of its representative inputs.
//
// The other packages are not type-checked: advisoryTextGuard refuses any
// literal of theirs that names the advisories table with a write or a
// lock (a statement split over two of their literals, one naming the table
// and one the write or the clause, is not seen: they hold no SQL on
// advisories but the excepted test fixture). testdb.WithSeededAdvisories (a multi-row upsert)
// is that exception: its callers are tests, and tests are not read.
func advisoryLockCensus(t *testing.T, r advisoryLockReading) advisoryLockCensusResult {
	t.Helper()
	var res advisoryLockCensusResult
	calls := advisoryCallSites(t, r.files)

	// The statements the reading has at each place, less the constants'
	// own: what is left there is the holes'.
	type place struct {
		file, decl string
		line       int
	}
	at := map[place][]string{}
	for _, s := range r.stmts {
		p := place{s.File, s.Decl, s.Line}
		at[p] = append(at[p], s.SQL)
	}
	for _, a := range r.args {
		if a.Kind == sqlscan.StrictHole || a.Kind == sqlscan.StrictQueued || a.Kind == sqlscan.StrictParameter {
			continue
		}
		p := place{a.File, a.Decl, a.Line}
		for i, s := range at[p] {
			if s == a.Text {
				at[p] = append(at[p][:i:i], at[p][i+1:]...)
				break
			}
		}
	}

	type site struct {
		a sqlscan.StrictArg
		// ordered: every statement of the argument locks advisories in
		// byte order, with no problem; partial: one of them may hold fewer
		// rows than it names; writes: what it writes of several.
		ordered, partial bool
		writes           []string
		call             *advisoryCallSite
	}
	var sites []site
	// Each text is read once (the registered builders give some thousands
	// of statements, 2,254 distinct, 14.7 MB). Under the race detector a
	// pattern over all of it took seconds and a substring search does not:
	// a text is cleaned of comments, matched and parsed only when it names
	// advisories and holds a word a locking clause or a write needs.
	type reading struct {
		// clean: the text as the literal pass compares it ("" until it is
		// needed); judged: it names advisories and has a locking clause or
		// a word that writes, and j is its parse.
		clean  string
		judged bool
		j      advisoryJudgement
	}
	var wholes []string
	read := map[string]*reading{}
	cleanOf := func(text string) string {
		m := read[text]
		if m.clean == "" {
			m.clean = srctest.NormalizeWS(srctest.StripSQLComments(text))
		}
		return m.clean
	}
	readText := func(text string) *reading {
		if m := read[text]; m != nil {
			return m
		}
		m := &reading{}
		read[text] = m
		wholes = append(wholes, text)
		low := strings.ToLower(text)
		if strings.Contains(low, "advisories") && (strings.Contains(low, "update") || strings.Contains(low, "share") ||
			strings.Contains(low, "delete") || strings.Contains(low, "merge") || strings.Contains(low, "insert")) {
			clean := cleanOf(text)
			m.judged = advisoryNamedRe.MatchString(clean) && (sqlLockClauseRe.MatchString(clean) || sqlRowWriteRe.MatchString(clean))
		}
		if m.judged {
			m.j = advisoryLockJudge(text)
		}
		return m
	}
	for _, a := range r.args {
		var texts []string
		switch a.Kind {
		case sqlscan.StrictQueued, sqlscan.StrictParameter:
			continue
		case sqlscan.StrictHole:
			texts = at[place{a.File, a.Decl, a.Line}]
			if len(texts) == 0 {
				res.problems = append(res.problems, fmt.Sprintf("%s:%d (%s): an SQL argument the census cannot judge: the reading has no statement of it (%s; register its builder as executed: TestNoProtectedWriteGoesUnread): %s", a.File, a.Line, a.Decl, a.Why, a.Expr))
				continue
			}
		default:
			texts = []string{a.Text}
		}
		s := site{a: a, ordered: true, call: calls.of(a)}
		locks, writes := 0, 0
		for _, text := range texts {
			// A statement with no locking clause and no word that writes
			// can do neither: it is not parsed.
			m := readText(text)
			if !m.judged {
				s.ordered = false
				continue
			}
			j := m.j
			if j.err != nil {
				s.ordered = false
				res.problems = append(res.problems, fmt.Sprintf("%s:%d (%s): a statement that may lock or write advisories is not read by PostgreSQL's parser: %v", a.File, a.Line, a.Decl, j.err))
				continue
			}
			for _, p := range j.problems {
				res.problems = append(res.problems, fmt.Sprintf("%s:%d (%s): %s:\n%s", a.File, a.Line, a.Decl, p, cleanOf(text)))
			}
			locks = max(locks, j.locks)
			writes = max(writes, len(j.multiWrites))
			s.ordered = s.ordered && j.ordered > 0 && len(j.problems) == 0
			s.partial = s.partial || j.partial > 0
			for _, w := range j.multiWrites {
				if !slicesContains(s.writes, w) {
					s.writes = append(s.writes, w)
				}
			}
		}
		res.locks += locks
		res.multiWrites += writes
		sites = append(sites, s)
	}
	for _, w := range sites {
		if len(w.writes) == 0 || advisoryLockRunners[w.a.Callee] || advisoryLockedByCallers[w.a.Decl] {
			continue
		}
		why := "no byte-order lock of them before it in its function"
		for _, l := range sites {
			if !l.ordered || l.a.Decl != w.a.Decl || l.a.Ordinal >= w.a.Ordinal {
				continue
			}
			if why = lockPairing(calls, l.call, w.call, l.partial); why == "" {
				break
			}
		}
		if why != "" {
			res.problems = append(res.problems, fmt.Sprintf("%s:%d (%s): %s several advisories with no byte-order lock of the rows it writes before it (a statement of its own, ORDER BY vuln_id COLLATE \"C\" FOR NO KEY UPDATE, on its transaction): %s. An UPDATE alone locks in the plan's order, the database's collation",
				w.a.File, w.a.Line, w.a.Decl, strings.Join(w.writes, ", "), why))
		}
	}
	// Each call of a function whose callers lock (advisoryLockedByCallers)
	// is paired as a write is, on the transaction it is handed, with the
	// identifiers it is handed (V6-5, round 6): one identifier written out
	// ([]string{x}) is one row, with no order to get wrong.
	res.doorCalls = len(calls.doors)
	for _, d := range calls.doors {
		if d.problem != "" {
			res.problems = append(res.problems, fmt.Sprintf("%s: %s calls %s, whose callers lock the advisories it writes: %s", d.pos, d.caller, d.callee, d.problem))
			continue
		}
		if d.one {
			continue
		}
		why := "no byte-order lock of them before it in its function"
		for _, l := range sites {
			if !l.ordered || l.call == nil || l.call.decl != d.site.decl || l.call.end > d.site.pos {
				continue
			}
			if why = lockPairing(calls, l.call, d.site, l.partial); why == "" {
				break
			}
		}
		if why != "" {
			res.problems = append(res.problems, fmt.Sprintf("%s: %s calls %s over several advisories, whose callers lock them, with no byte-order lock of them before it on the transaction it hands (ORDER BY vuln_id COLLATE \"C\" FOR NO KEY UPDATE): %s", d.pos, d.caller, d.callee, why))
		}
	}
	for _, st := range sqlscan.Statements(r.files) {
		if !sqlLockClauseRe.MatchString(st.SQL) {
			continue
		}
		named, tableless := advisoryNamedRe.MatchString(st.SQL), !sqlFromTableRe.MatchString(st.SQL)
		if !named && !tableless {
			continue
		}
		piece := srctest.NormalizeWS(st.SQL)
		// A whole holds the piece only if its raw text holds the piece's
		// longest word (cleaning only drops comments and spaces): the
		// search that is cheap first.
		word := ""
		for _, f := range strings.Fields(piece) {
			if len(f) > len(word) {
				word = f
			}
		}
		inWhole := false
		for _, w := range wholes {
			if strings.Contains(w, word) && strings.Contains(cleanOf(w), piece) {
				inWhole = true
				break
			}
		}
		switch {
		case inWhole:
		case named:
			res.problems = append(res.problems, fmt.Sprintf("%s: a literal with a locking clause that names advisories stands in no statement the census reads whole:\n%s", st.File, piece))
		default:
			res.problems = append(res.problems, fmt.Sprintf("%s: a literal with a locking clause and no table stands in no statement the census reads whole (the tail of a lock the census cannot judge):\n%s", st.File, piece))
		}
	}
	res.problems = append(res.problems, advisoryTextGuard(t, r)...)
	return res
}

// advisoryTextGuard reads the string literals of the packages the census
// does not type-check (r.others): one that names the advisories table with
// a write or a locking clause is refused unless its declaration is
// excepted (r.exceptions); an exception that excepts nothing, or whose
// declaration a non-test file of the store or of those packages refers to,
// is refused.
func advisoryTextGuard(t *testing.T, r advisoryLockReading) []string {
	t.Helper()
	var problems []string
	used := map[string]bool{}
	referred := map[string]string{}
	excepted := map[string]bool{}
	for k := range r.exceptions {
		excepted[k[strings.LastIndex(k, " ")+1:]] = true
	}
	all := map[string]string{}
	for n, s := range r.files {
		all[n] = s
	}
	for _, files := range r.others {
		for n, s := range files {
			all[n] = s
		}
	}
	names := make([]string, 0, len(all))
	for n := range all {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, name := range names {
		// The store's files are read only for references to an excepted
		// declaration, and only those that name one.
		_, inStore := r.files[name]
		if inStore {
			names := false
			for n := range excepted {
				names = names || strings.Contains(all[name], n)
			}
			if !names {
				continue
			}
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, all[name], parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			decl := strictDeclNameOf(d)
			ast.Inspect(d, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.Ident:
					if excepted[x.Name] {
						if fd, ok := d.(*ast.FuncDecl); !ok || fd.Name != x {
							referred[x.Name] = name
						}
					}
				case *ast.BasicLit:
					if inStore || x.Kind != token.STRING || !strings.Contains(strings.ToLower(x.Value), "advisories") {
						return true
					}
					s, err := strconv.Unquote(x.Value)
					if err != nil || !advisoriesTableRe.MatchString(s) || (!sqlRowWriteRe.MatchString(s) && !sqlLockClauseRe.MatchString(s)) {
						return true
					}
					if _, ok := r.exceptions[name+" "+decl]; ok {
						used[name+" "+decl] = true
						return true
					}
					problems = append(problems, fmt.Sprintf("%s (%s): a literal that names the advisories table with a write or a lock, in a package the census does not type-check: advisory SQL belongs in the store (internal/db), where the census judges it whole:\n%.300s", name, decl, srctest.NormalizeWS(s)))
				}
				return true
			})
		}
	}
	keys := make([]string, 0, len(r.exceptions))
	for k := range r.exceptions {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		if !used[k] {
			problems = append(problems, fmt.Sprintf("the text guard's exception %q excepts no literal: delete it", k))
		}
		if n := k[strings.LastIndex(k, " ")+1:]; referred[n] != "" {
			problems = append(problems, fmt.Sprintf("the text guard excepts %q because %s, and the non-test file %s refers to it", k, r.exceptions[k], referred[n]))
		}
	}
	return problems
}

// strictDeclNameOf names a top-level declaration as sqlscan does: Recv.Name
// for a method, the function's name, or the first name a GenDecl declares.
func strictDeclNameOf(d ast.Decl) string {
	switch x := d.(type) {
	case *ast.FuncDecl:
		if x.Recv != nil && len(x.Recv.List) > 0 {
			rt := x.Recv.List[0].Type
			if st, ok := rt.(*ast.StarExpr); ok {
				rt = st.X
			}
			if id, ok := rt.(*ast.Ident); ok {
				return id.Name + "." + x.Name.Name
			}
		}
		return x.Name.Name
	case *ast.GenDecl:
		for _, sp := range x.Specs {
			switch s := sp.(type) {
			case *ast.ValueSpec:
				if len(s.Names) > 0 {
					return s.Names[0].Name
				}
			case *ast.TypeSpec:
				return s.Name.Name
			}
		}
	}
	return ""
}

// advisoryCallSite is the call an SQL argument of the store stands in, or
// a call of a function whose callers lock (advisoryDoorCall).
type advisoryCallSite struct {
	// recv: the receiver as written ("tx"), "" for a call of a function;
	// for a call of a door, the transaction it is handed.
	recv string
	// args: the arguments the statement is handed, as written: those
	// after its text (the context and anything before the text are not
	// the statement's; V6-4, round 6), or a door's arguments but its
	// context and its transaction. lhs: the names its results are given
	// ("rows", "_"), when it is the one call on the right of an
	// assignment.
	args, lhs []string
	pos, end  token.Pos
	// fn: the innermost function the call stands in; decl: its top-level
	// declaration.
	fn   ast.Node
	decl *ast.FuncDecl
}

// advisoryDoorCall is one call of a function whose callers lock
// (advisoryLockedByCallers).
type advisoryDoorCall struct {
	site                *advisoryCallSite
	pos, caller, callee string
	// one: it is handed one identifier written out ([]string{x}).
	one bool
	// problem: why the call cannot be paired (no declaration of the
	// callee among the files, no pgx.Tx parameter, no such argument).
	problem string
}

// advisoryCallIndex finds the call of an SQL argument by its file, line
// and expression as sqlscan prints it; doors are the calls of the
// functions whose callers lock.
type advisoryCallIndex struct {
	fset  *token.FileSet
	sites map[string]*advisoryCallSite
	doors []advisoryDoorCall
}

func (ix advisoryCallIndex) of(a sqlscan.StrictArg) *advisoryCallSite {
	return ix.sites[fmt.Sprintf("%s:%d:%s", a.File, a.Line, a.Expr)]
}

// printedExpr prints an expression as sqlscan does (its fields joined by
// one space).
func printedExpr(fset *token.FileSet, n ast.Node) string {
	var b strings.Builder
	_ = printer.Fprint(&b, fset, n)
	return strings.Join(strings.Fields(b.String()), " ")
}

// advisoryDoorParams are where a door's context, transaction and
// identifiers stand among its parameters (-1: none); twice: the files
// declare a function of its name more than once, so the census cannot
// tell which one a call runs.
type advisoryDoorParams struct {
	ctx, tx, ids int
	twice        bool
}

// advisoryCallSites indexes every argument of every call of the files. A
// key two calls share is held by neither (nil): the census cannot tell
// which call it is. It also lists every call of a function whose callers
// lock, read against that function's declaration among the files.
func advisoryCallSites(t *testing.T, files map[string]string) advisoryCallIndex {
	t.Helper()
	ix := advisoryCallIndex{fset: token.NewFileSet(), sites: map[string]*advisoryCallSite{}}
	seen := map[string]bool{}
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	parsed := make([]*ast.File, 0, len(names))
	doors := map[string]advisoryDoorParams{}
	for _, name := range names {
		f, err := parser.ParseFile(ix.fset, name, files[name], parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		parsed = append(parsed, f)
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Recv != nil || !advisoryLockedByCallers[fd.Name.Name] {
				continue
			}
			if p, seen := doors[fd.Name.Name]; seen {
				p.twice = true
				doors[fd.Name.Name] = p
				continue
			}
			p := advisoryDoorParams{ctx: -1, tx: -1, ids: -1}
			i := 0
			for _, field := range fd.Type.Params.List {
				ty := printedExpr(ix.fset, field.Type)
				for range max(1, len(field.Names)) {
					switch {
					case ty == "context.Context" && p.ctx < 0:
						p.ctx = i
					case ty == "pgx.Tx" && p.tx < 0:
						p.tx = i
					case ty == "[]string" && p.ids < 0:
						p.ids = i
					}
					i++
				}
			}
			doors[fd.Name.Name] = p
		}
	}
	for _, f := range parsed {
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			var stack []ast.Node
			ast.Inspect(fd, func(n ast.Node) bool {
				if n == nil {
					stack = stack[:len(stack)-1]
					return true
				}
				if call, ok := n.(*ast.CallExpr); ok {
					var fn ast.Node = fd
					for i := len(stack) - 1; i >= 0; i-- {
						if fl, ok := stack[i].(*ast.FuncLit); ok {
							fn = fl
							break
						}
					}
					var recv string
					if sel, ok := call.Fun.(*ast.SelectorExpr); ok {
						recv = printedExpr(ix.fset, sel.X)
					}
					var lhs []string
					if as, ok := stack[len(stack)-1].(*ast.AssignStmt); ok && len(as.Rhs) == 1 && as.Rhs[0] == call {
						for _, l := range as.Lhs {
							lhs = append(lhs, printedExpr(ix.fset, l))
						}
					}
					for i, arg := range call.Args {
						key := fmt.Sprintf("%s:%d:%s", ix.fset.Position(call.Pos()).Filename, ix.fset.Position(arg.Pos()).Line, printedExpr(ix.fset, arg))
						if seen[key] {
							ix.sites[key] = nil
							continue
						}
						seen[key] = true
						s := &advisoryCallSite{recv: recv, lhs: lhs, pos: call.Pos(), end: call.End(), fn: fn, decl: fd}
						for _, o := range call.Args[i+1:] {
							s.args = append(s.args, printedExpr(ix.fset, o))
						}
						ix.sites[key] = s
					}
					if id, ok := call.Fun.(*ast.Ident); ok && advisoryLockedByCallers[id.Name] && !(fd.Recv == nil && advisoryLockedByCallers[fd.Name.Name]) {
						ix.doors = append(ix.doors, advisoryDoorCallOf(ix.fset, call, id.Name, doors, fn, fd))
					}
				}
				stack = append(stack, n)
				return true
			})
		}
	}
	return ix
}

// advisoryDoorCallOf reads one call of a door against its parameters.
func advisoryDoorCallOf(fset *token.FileSet, call *ast.CallExpr, callee string, doors map[string]advisoryDoorParams, fn ast.Node, fd *ast.FuncDecl) advisoryDoorCall {
	d := advisoryDoorCall{pos: fset.Position(call.Pos()).String(), caller: fd.Name.Name, callee: callee}
	p, declared := doors[callee]
	switch {
	case !declared:
		d.problem = "the census finds no declaration of it among the files, so it cannot tell which argument is the transaction"
		return d
	case p.twice:
		d.problem = "the files declare a function of its name more than once, so the census cannot tell which one the call runs"
		return d
	case p.tx < 0 || p.tx >= len(call.Args):
		d.problem = "it has no pgx.Tx parameter the call hands a transaction to, so the census cannot tell the transaction it writes on"
		return d
	}
	d.site = &advisoryCallSite{recv: printedExpr(fset, call.Args[p.tx]), pos: call.Pos(), end: call.End(), fn: fn, decl: fd}
	for i, a := range call.Args {
		if i != p.ctx && i != p.tx {
			d.site.args = append(d.site.args, printedExpr(fset, a))
		}
	}
	if p.ids >= 0 && p.ids < len(call.Args) {
		if cl, ok := call.Args[p.ids].(*ast.CompositeLit); ok && printedExpr(fset, cl.Type) == "[]string" && len(cl.Elts) == 1 {
			d.one = true
		}
	}
	return d
}

// lockPairing says why the lock at l does not cover the write at w, or ""
// when it does: both in one function, on one transaction or batch that
// nothing ends or replaces between them, the write handed a value made
// from the rows the lock returned, or every argument of the lock (the
// lock handed at least one, and holding every row it names: not partial,
// SKIP LOCKED or under a LIMIT or an OFFSET).
func lockPairing(ix advisoryCallIndex, l, w *advisoryCallSite, partial bool) string {
	switch {
	case l == nil || w == nil:
		return "the census cannot tell the call the lock or the write stands in"
	case l.fn != w.fn:
		return "the lock stands in another function than the write"
	case l.recv == "" || l.recv != w.recv:
		return fmt.Sprintf("the lock runs on %q and the write on %q: not one transaction", l.recv, w.recv)
	case !isTransactionIn(ix.fset, w.decl, l.recv):
		return fmt.Sprintf("the lock and the write run on %q, which is neither a pgx.Tx, a Begin's result nor a pgx.Batch: a pool or a connection runs each statement in a transaction of its own", l.recv)
	}
	// The rows the lock returned are its first result; a value made from
	// them is the first result of a call handed them (not the error
	// beside either).
	rows := ""
	if len(l.lhs) > 0 && l.lhs[0] != "_" {
		rows = l.lhs[0]
	}
	var ended string
	var derived []string
	ast.Inspect(l.fn, func(n ast.Node) bool {
		if n == nil || ended != "" {
			return false
		}
		switch x := n.(type) {
		case *ast.DeferStmt:
			return false
		case *ast.FuncLit:
			return x == l.fn
		}
		if n.Pos() < l.end || n.Pos() >= w.pos {
			return n.Pos() < w.pos && n.End() > l.end
		}
		switch x := n.(type) {
		case *ast.CallExpr:
			if sel, ok := x.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "Commit" || sel.Sel.Name == "Rollback" || sel.Sel.Name == "SendBatch") {
				on := []string{printedExpr(ix.fset, sel.X)}
				for _, a := range x.Args {
					on = append(on, printedExpr(ix.fset, a))
				}
				if slicesContains(on, l.recv) {
					ended = fmt.Sprintf("%s ends the transaction between the lock and the write", printedExpr(ix.fset, x.Fun))
				}
			}
		case *ast.AssignStmt:
			for _, lv := range x.Lhs {
				if printedExpr(ix.fset, lv) == l.recv {
					ended = fmt.Sprintf("%s is given another value between the lock and the write", l.recv)
				}
			}
			if rows == "" || len(x.Rhs) != 1 || len(x.Lhs) == 0 {
				return true
			}
			call, ok := x.Rhs[0].(*ast.CallExpr)
			if !ok {
				return true
			}
			for _, a := range call.Args {
				if printedExpr(ix.fset, a) == rows {
					if lv := printedExpr(ix.fset, x.Lhs[0]); lv != "_" {
						derived = append(derived, lv)
					}
					break
				}
			}
		}
		return true
	})
	if ended != "" {
		return ended
	}
	for _, a := range w.args {
		if slicesContains(derived, a) {
			return ""
		}
	}
	switch {
	case partial:
		return "the lock may hold fewer rows than it names (SKIP LOCKED passes over those another holds; a LIMIT or an OFFSET locks some), and the write is not handed a value made from the rows it returned: only those are shown locked"
	case len(l.args) == 0:
		return "the lock is handed no argument but its context, and the write is not handed a value made from the rows it returned: the rows written are not shown to be the rows locked"
	}
	for _, a := range l.args {
		if !slicesContains(w.args, a) {
			return fmt.Sprintf("the lock is handed %s and the write is not, nor a value made from the rows the lock returned: the rows written are not shown to be the rows locked", a)
		}
	}
	return ""
}

// isTransactionIn says whether name is, somewhere in the declaration, a
// parameter of type pgx.Tx or *pgx.Batch, a result of a Begin or BeginTx,
// or a new pgx.Batch.
func isTransactionIn(fset *token.FileSet, fd *ast.FuncDecl, name string) bool {
	found := false
	typed := func(fl *ast.FieldList) {
		if fl == nil {
			return
		}
		for _, f := range fl.List {
			ty := printedExpr(fset, f.Type)
			if ty != "pgx.Tx" && ty != "*pgx.Batch" {
				continue
			}
			for _, n := range f.Names {
				found = found || n.Name == name
			}
		}
	}
	ast.Inspect(fd, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncType:
			typed(x.Params)
		case *ast.AssignStmt:
			if len(x.Rhs) != 1 || len(x.Lhs) == 0 || printedExpr(fset, x.Lhs[0]) != name {
				return true
			}
			switch r := x.Rhs[0].(type) {
			case *ast.CallExpr:
				if sel, ok := r.Fun.(*ast.SelectorExpr); ok && (sel.Sel.Name == "Begin" || sel.Sel.Name == "BeginTx") {
					found = true
				}
			case *ast.UnaryExpr:
				found = found || printedExpr(fset, r) == "&pgx.Batch{}"
			}
		}
		return true
	})
	return found
}

func slicesContains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// advisoryJudgement is what one statement's parse tree says.
type advisoryJudgement struct {
	err error
	// locks: SELECTs that lock advisories; ordered: those of them that
	// lock in byte order (not by one identifier); partial: those that may
	// hold fewer rows than they name (SKIP LOCKED, LIMIT, OFFSET).
	locks, ordered, partial int
	// problems: lock shapes the census refuses.
	problems []string
	// multiWrites: writes of advisories that are not of one row.
	multiWrites []string
}

// advisoryLockJudge reads one statement text (or several) through
// PostgreSQL's parser.
func advisoryLockJudge(sql string) advisoryJudgement {
	var j advisoryJudgement
	out, err := pgparser.ParseToJSON(sql)
	if err != nil {
		j.err = err
		return j
	}
	var tree struct {
		Stmts []struct {
			Stmt any `json:"stmt"`
		} `json:"stmts"`
	}
	if err := json.Unmarshal([]byte(out), &tree); err != nil {
		j.err = err
		return j
	}
	for _, s := range tree.Stmts {
		clauses := countKey(s.Stmt, "LockingClause")
		walkNodes(s.Stmt, func(kind string, n map[string]any) {
			switch kind {
			case "SelectStmt":
				judgeAdvisorySelect(&j, n, clauses)
			case "UpdateStmt", "DeleteStmt":
				rel, _ := n["relation"].(map[string]any)
				if !isAdvisories(rel) {
					return
				}
				if !whereNamesOneRow(n["whereClause"], relName(rel)) {
					j.multiWrites = append(j.multiWrites, strings.TrimSuffix(strings.ToUpper(kind), "STMT")+" of")
				}
			case "MergeStmt":
				if rel, _ := n["relation"].(map[string]any); isAdvisories(rel) {
					j.multiWrites = append(j.multiWrites, "MERGE into")
				}
			case "InsertStmt":
				rel, _ := n["relation"].(map[string]any)
				oc, _ := n["onConflictClause"].(map[string]any)
				if !isAdvisories(rel) || oc == nil || oc["action"] != "ONCONFLICT_UPDATE" {
					return
				}
				sel, _ := n["selectStmt"].(map[string]any)
				ss, _ := sel["SelectStmt"].(map[string]any)
				if vl, _ := ss["valuesLists"].([]any); len(vl) != 1 {
					j.multiWrites = append(j.multiWrites, "INSERT ... ON CONFLICT DO UPDATE of")
				}
			}
		})
	}
	return j
}

// judgeAdvisorySelect judges one SELECT with a locking clause: when it
// locks advisories, the shape. clauses is the statement's number of
// locking clauses.
func judgeAdvisorySelect(j *advisoryJudgement, sel map[string]any, clauses int) {
	lcs, _ := sel["lockingClause"].([]any)
	if len(lcs) == 0 {
		return
	}
	// The FROM items of this SELECT by the name a locking clause gives
	// them; each with the relations it locks.
	items := map[string][]map[string]any{}
	var all []map[string]any
	var addItem func(n any)
	addItem = func(n any) {
		m, _ := n.(map[string]any)
		if rv, ok := m["RangeVar"].(map[string]any); ok {
			items[relName(rv)] = append(items[relName(rv)], rv)
			all = append(all, rv)
			return
		}
		if je, ok := m["JoinExpr"].(map[string]any); ok {
			addItem(je["larg"])
			addItem(je["rarg"])
			return
		}
		// A sub-select or function in FROM: every table inside it.
		var inner []map[string]any
		walkNodes(m, func(kind string, n map[string]any) {
			if kind == "RangeVar" {
				inner = append(inner, n)
			}
		})
		alias := ""
		for _, v := range m {
			if vm, ok := v.(map[string]any); ok {
				if a, ok := vm["alias"].(map[string]any); ok {
					alias, _ = a["aliasname"].(string)
				}
			}
		}
		items[alias] = append(items[alias], inner...)
		all = append(all, inner...)
	}
	from, _ := sel["fromClause"].([]any)
	for _, f := range from {
		addItem(f)
	}
	for _, lc := range lcs {
		l, _ := lc.(map[string]any)["LockingClause"].(map[string]any)
		var locked []map[string]any
		if rels, _ := l["lockedRels"].([]any); len(rels) > 0 {
			for _, r := range rels {
				rv, _ := r.(map[string]any)["RangeVar"].(map[string]any)
				locked = append(locked, items[relName(rv)]...)
			}
		} else {
			locked = all
		}
		adv := 0
		for _, rv := range locked {
			if isAdvisories(rv) {
				adv++
			}
		}
		if adv == 0 {
			continue
		}
		j.locks++
		// SKIP LOCKED passes over a row another transaction holds, and a
		// LIMIT or an OFFSET locks some of the rows the WHERE names: such a
		// lock holds the rows it returned, not every row it was handed
		// (V6-3, round 6; lockPairing). NOWAIT fails instead of waiting: it
		// holds every row or the statement fails.
		if l["waitPolicy"] == "LockWaitSkip" || sel["limitCount"] != nil || sel["limitOffset"] != nil {
			j.partial++
		}
		switch {
		case l["strength"] != "LCS_FORNOKEYUPDATE":
			j.problems = append(j.problems, "it locks advisories "+fmt.Sprint(l["strength"])+", not FOR NO KEY UPDATE")
		case clauses != 1:
			j.problems = append(j.problems, fmt.Sprintf("a statement that locks advisories has %d locking clauses: one per statement, so its order is the one judged", clauses))
		case len(locked) != 1:
			j.problems = append(j.problems, "it locks advisories together with another table (name the advisories alone: FOR NO KEY UPDATE OF its alias)")
		default:
			name := relName(locked[0])
			switch {
			case sortsByOwnKeyInBytes(sel["sortClause"], name):
				j.ordered++
			case whereNamesOneRow(sel["whereClause"], name):
			default:
				j.problems = append(j.problems, "it locks advisories neither one by its identifier (its own WHERE "+name+".vuln_id = $1) nor ORDER BY "+name+".vuln_id COLLATE \"C\" alone")
			}
		}
	}
}

// sortsByOwnKeyInBytes: the ORDER BY is exactly name.vuln_id COLLATE "C"
// (or the bare column).
func sortsByOwnKeyInBytes(sc any, name string) bool {
	keys, _ := sc.([]any)
	if len(keys) != 1 {
		return false
	}
	sb, _ := keys[0].(map[string]any)["SortBy"].(map[string]any)
	node, _ := sb["node"].(map[string]any)
	cc, _ := node["CollateClause"].(map[string]any)
	if cc == nil {
		return false
	}
	coll := stringsOf(cc["collname"])
	return len(coll) == 1 && coll[0] == "C" && isOwnVulnID(cc["arg"], name)
}

// whereNamesOneRow: the WHERE is, or has as a conjunct, vuln_id = $1 of
// the named table.
func whereNamesOneRow(w any, name string) bool {
	m, _ := w.(map[string]any)
	if m == nil {
		return false
	}
	if be, ok := m["BoolExpr"].(map[string]any); ok {
		if be["boolop"] != "AND_EXPR" {
			return false
		}
		args, _ := be["args"].([]any)
		for _, a := range args {
			if whereNamesOneRow(a, name) {
				return true
			}
		}
		return false
	}
	ae, _ := m["A_Expr"].(map[string]any)
	if ae == nil || ae["kind"] != "AEXPR_OP" {
		return false
	}
	if op := stringsOf(ae["name"]); len(op) != 1 || op[0] != "=" {
		return false
	}
	return isOwnVulnID(ae["lexpr"], name) && isParamOne(ae["rexpr"])
}

func isParamOne(n any) bool {
	m, _ := n.(map[string]any)
	if tc, ok := m["TypeCast"].(map[string]any); ok {
		tn, _ := tc["typeName"].(map[string]any)
		if _, array := tn["arrayBounds"]; array {
			return false
		}
		return isParamOne(tc["arg"])
	}
	pr, _ := m["ParamRef"].(map[string]any)
	num, _ := pr["number"].(float64)
	return pr != nil && num == 1
}

// isOwnVulnID: a column reference name.vuln_id, or vuln_id alone.
func isOwnVulnID(n any, name string) bool {
	m, _ := n.(map[string]any)
	cr, _ := m["ColumnRef"].(map[string]any)
	f := stringsOf(cr["fields"])
	switch len(f) {
	case 1:
		return f[0] == "vuln_id"
	case 2:
		return f[0] == name && f[1] == "vuln_id"
	}
	return false
}

// isAdvisories: the relation is aveloxis_data.advisories (or advisories
// with no schema, which a search_path could make it).
func isAdvisories(rv map[string]any) bool {
	if rv == nil || rv["relname"] != "advisories" {
		return false
	}
	s, _ := rv["schemaname"].(string)
	return s == "" || s == "aveloxis_data"
}

// relName: the name a relation is referred to by, its alias or its own.
func relName(rv map[string]any) string {
	if a, ok := rv["alias"].(map[string]any); ok {
		if n, _ := a["aliasname"].(string); n != "" {
			return n
		}
	}
	n, _ := rv["relname"].(string)
	return n
}

func stringsOf(n any) []string {
	var out []string
	list, _ := n.([]any)
	for _, e := range list {
		s, _ := e.(map[string]any)["String"].(map[string]any)
		v, _ := s["sval"].(string)
		out = append(out, v)
	}
	return out
}

// walkNodes calls f for every node of the tree, by its kind.
func walkNodes(n any, f func(kind string, n map[string]any)) {
	switch v := n.(type) {
	case map[string]any:
		for k, c := range v {
			if m, ok := c.(map[string]any); ok && k != "" && k[0] >= 'A' && k[0] <= 'Z' {
				f(k, m)
			}
			walkNodes(c, f)
		}
	case []any:
		for _, c := range v {
			walkNodes(c, f)
		}
	}
}

func countKey(n any, key string) int {
	c := 0
	walkNodes(n, func(kind string, _ map[string]any) {
		if kind == key {
			c++
		}
	})
	return c
}
