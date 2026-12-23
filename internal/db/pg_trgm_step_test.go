// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package db

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Tests for the pg_trgm step of the migrate (migrateReposTrgmIndex): the
// statement that installs the extension, the read of the catalog for the
// gin_trgm_ops operator class, what the step logs for each way the two can
// end, and when it builds the index. The step is one function; the tests
// drive it whole, with a scripted database at the unit tier and real ones at
// the database tier.

// unconnectedTrgmStore is a store over a pool that has never dialled: the
// address is the discard port of this host, and the tests that use it fail
// before any connection is tried (a cancelled context, a closed pool).
func unconnectedTrgmStore(t *testing.T) *PostgresStore {
	t.Helper()
	pool, err := OpenPool(context.Background(), "postgres://nobody:nothing@127.0.0.1:9/nowhere?sslmode=disable")
	if err != nil {
		t.Fatalf("build the pool: %v", err)
	}
	t.Cleanup(pool.Close)
	return &PostgresStore{pool: pool, logger: slog.New(slog.DiscardHandler)}
}

// closedPoolError is the error a read over a closed pool really gives.
func closedPoolError(t *testing.T) error {
	t.Helper()
	pg := unconnectedTrgmStore(t)
	pg.pool.Close()
	var one int
	err := pg.pool.QueryRow(context.Background(), `SELECT 1`).Scan(&one)
	if err == nil {
		t.Fatal("a closed pool gave no error")
	}
	return err
}

// TestGinTrgmOpsSchemaAFailedReadIsAnError: a read of the catalog that fails
// is returned as its error. Before, every failure came back as "", the
// answer for "no schema holds the class", and the migrate then logged that
// the class was not found.
func TestGinTrgmOpsSchemaAFailedReadIsAnError(t *testing.T) {
	t.Run("a cancelled context", func(t *testing.T) {
		pg := unconnectedTrgmStore(t)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		schema, err := ginTrgmOpsSchema(ctx, pg.pool)
		if !errors.Is(err, context.Canceled) {
			t.Errorf("ginTrgmOpsSchema under a cancelled context: error = %v; want context.Canceled", err)
		}
		if schema != "" {
			t.Errorf("ginTrgmOpsSchema under a cancelled context: schema = %q; want none", schema)
		}
	})
	t.Run("a closed pool", func(t *testing.T) {
		pg := unconnectedTrgmStore(t)
		pg.pool.Close()
		schema, err := ginTrgmOpsSchema(context.Background(), pg.pool)
		if err == nil || errors.Is(err, pgx.ErrNoRows) {
			t.Errorf("ginTrgmOpsSchema over a closed pool: error = %v; want the pool's error (a failed read is not \"absent\")", err)
		}
		if schema != "" {
			t.Errorf("ginTrgmOpsSchema over a closed pool: schema = %q; want none", schema)
		}
	})
}

// oneRowQuerier answers every QueryRow with one row: a schema name, or the
// error its Scan gives.
type oneRowQuerier struct {
	schema string
	err    error
	// method and opclass are the arguments of the last QueryRow.
	method, opclass any
}

func (q *oneRowQuerier) QueryRow(_ context.Context, _ string, args ...any) pgx.Row {
	if len(args) == 2 {
		q.method, q.opclass = args[0], args[1]
	}
	return q
}

func (q *oneRowQuerier) Scan(dest ...any) error {
	if q.err != nil {
		return q.err
	}
	*dest[0].(*string) = q.schema
	return nil
}

// TestOpclassSchemaReadsOnlyNoRowsAsAbsent: of every way the read can end,
// only pgx.ErrNoRows (the read answered, with nothing) is "no schema holds
// the class". Any other error is returned as itself.
func TestOpclassSchemaReadsOnlyNoRowsAsAbsent(t *testing.T) {
	// 57014 is what PostgreSQL answers to a statement cancelled by
	// statement_timeout: a read that did not finish, not an absent class.
	timedOut := &pgconn.PgError{Severity: "ERROR", Code: "57014", Message: "canceling statement due to statement timeout"}
	for _, tc := range []struct {
		name       string
		q          *oneRowQuerier
		wantSchema string
		wantErr    error
	}{
		{name: "a row", q: &oneRowQuerier{schema: "public"}, wantSchema: "public"},
		{name: "no rows", q: &oneRowQuerier{err: pgx.ErrNoRows}},
		{name: "a statement timeout", q: &oneRowQuerier{err: timedOut}, wantErr: timedOut},
		{name: "a cancelled context", q: &oneRowQuerier{err: context.Canceled}, wantErr: context.Canceled},
		{name: "a deadline", q: &oneRowQuerier{err: context.DeadlineExceeded}, wantErr: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			schema, err := opclassSchema(context.Background(), tc.q, "gin", "gin_trgm_ops")
			if schema != tc.wantSchema {
				t.Errorf("schema = %q; want %q", schema, tc.wantSchema)
			}
			if tc.wantErr == nil && err != nil {
				t.Errorf("error = %v; want none", err)
			}
			if tc.wantErr != nil && !errors.Is(err, tc.wantErr) {
				t.Errorf("error = %v; want %v", err, tc.wantErr)
			}
			if tc.q.method != "gin" || tc.q.opclass != "gin_trgm_ops" {
				t.Errorf("the read was sent (%v, %v); want the access method first, then the class", tc.q.method, tc.q.opclass)
			}
		})
	}
}

// scriptedTrgmDB is the database of the pg_trgm step with its two answers
// scripted: what CREATE EXTENSION returns, and what the read of the catalog
// returns (a schema, pgx.ErrNoRows for "no row", or an error). It records the
// statements it was sent.
type scriptedTrgmDB struct {
	createErr error
	schema    string
	readErr   error

	execs []string
	reads []struct {
		sql  string
		args []any
	}
}

func (d *scriptedTrgmDB) Exec(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
	d.execs = append(d.execs, sql)
	return pgconn.CommandTag{}, d.createErr
}

func (d *scriptedTrgmDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	d.reads = append(d.reads, struct {
		sql  string
		args []any
	}{sql, args})
	return &oneRowQuerier{schema: d.schema, err: d.readErr}
}

// trgmWarning is one record the step logged: its level and message, and its
// error and hint attributes.
type trgmWarning struct {
	level     slog.Level
	msg, hint string
	err       error
	// attrs counts every attribute, so that one the test does not know fails.
	attrs int
}

// trgmWarnings collects the records of the step.
type trgmWarnings struct{ got []trgmWarning }

func (w *trgmWarnings) Enabled(context.Context, slog.Level) bool { return true }
func (w *trgmWarnings) WithAttrs([]slog.Attr) slog.Handler       { return w }
func (w *trgmWarnings) WithGroup(string) slog.Handler            { return w }
func (w *trgmWarnings) Handle(_ context.Context, r slog.Record) error {
	rec := trgmWarning{level: r.Level, msg: r.Message, attrs: r.NumAttrs()}
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "hint":
			rec.hint = a.Value.String()
		case "error":
			rec.err, _ = a.Value.Any().(error)
		}
		return true
	})
	w.got = append(w.got, rec)
	return nil
}

// runTrgmStep runs the step over db and returns what it logged and every
// schema it handed to the index build.
func runTrgmStep(ctx context.Context, db trgmStepDB) (logged []trgmWarning, built []string) {
	w := &trgmWarnings{}
	migrateReposTrgmIndex(ctx, db, slog.New(w), func(schema string) { built = append(built, schema) })
	return w.got, built
}

// The warnings of the step, whole. These are the texts an operator reads and
// acts on, and docs/guide/troubleshooting.md and the upgrade guide quote
// them: a change to one is made here and there on purpose, never by the way.
// They are written out here, apart from the step, so that an edit to the step
// alone fails.
const (
	wantTrgmCreateFailedMsg  = "failed to create pg_trgm extension; idx_repos_owner_name_trgm is not built in this run (monitor search uses sequential scans unless an earlier migrate built the index)"
	wantTrgmCreateFailedHint = "read the error: " +
		"'is not available', or 'could not open extension control file' with the reason 'No such file or directory', means the server did not find the files of the extension " +
		"(install the PostgreSQL contrib package; if it is installed, PostgreSQL 18 also says 'is not available' when extension_control_path leaves out the directory of the files or the server cannot search that directory); " +
		"'could not open extension control file' with the reason 'Permission denied' means the server is not allowed to read the file " +
		"(check the ownership and permissions of the file and its directories), and any other reason there is a problem on the database host that the reason names; " +
		"'permission denied to create extension' means the role needs the CREATE privilege on this database (pg_trgm is a trusted extension), or a superuser can run CREATE EXTENSION pg_trgm once; " +
		"for any other error, go by its text; then re-run migrate"

	wantTrgmReadFailedMsg  = "could not read whether the pg_trgm operator class gin_trgm_ops exists; skipping idx_repos_owner_name_trgm for this run"
	wantTrgmReadFailedHint = "the catalog read failed, so this says nothing about whether pg_trgm is installed; an index an earlier migrate built is untouched; re-run migrate"

	wantTrgmClassAbsentMsg  = "pg_trgm operator class gin_trgm_ops not found; skipping idx_repos_owner_name_trgm (monitor search will use sequential scans)"
	wantTrgmClassAbsentHint = `CREATE EXTENSION reported success, and the catalog read found no gin_trgm_ops operator class in any schema; verify that pg_trgm is installed in this database (\dx in psql), then re-run migrate`
)

// pgTrgmCreateErrors are answers of PostgreSQL to CREATE EXTENSION IF NOT
// EXISTS pg_trgm, as pgx hands them to the migrate. All but the last were
// printed by a PostgreSQL 18.7 server (the file paths are shortened here):
//
//   - 0A000: extension_control_path left out the directory of pg_trgm, and
//     again with the directory there and mode 000 (the server could not
//     search it).
//   - 42501, the control file: pg_trgm.control had mode 000.
//   - 42501, the role: a role without CREATE on the database.
//   - 3F000: the search_path named no schema.
//   - XX000: pg_trgm.control was a symbolic link to itself.
//   - 58P01, the library: the control file named a library that was not there.
//
// The last is PostgreSQL 14's report of a missing extension. It was not
// run: the text is the control file message above with the reason the
// server printed for the missing library.
var pgTrgmCreateErrors = []struct {
	name string
	err  *pgconn.PgError
	// phrase is what the hint and the troubleshooting guide quote for the
	// case, "" for a case they leave to the error's own text.
	phrase string
}{
	{"not available", &pgconn.PgError{Severity: "ERROR", Code: "0A000", Message: `extension "pg_trgm" is not available`}, "is not available"},
	{"control file not readable", &pgconn.PgError{Severity: "ERROR", Code: "42501", Message: `could not open extension control file "/usr/share/postgresql/18/extension/pg_trgm.control": Permission denied`}, "could not open extension control file"},
	{"role may not create", &pgconn.PgError{Severity: "ERROR", Code: "42501", Message: `permission denied to create extension "pg_trgm"`}, "permission denied to create extension"},
	{"no schema", &pgconn.PgError{Severity: "ERROR", Code: "3F000", Message: `no schema has been selected to create in`}, ""},
	{"symbolic link loop", &pgconn.PgError{Severity: "ERROR", Code: "XX000", Message: `could not access file "/usr/share/postgresql/18/extension/pg_trgm.control": Too many levels of symbolic links`}, ""},
	{"library missing", &pgconn.PgError{Severity: "ERROR", Code: "58P01", Message: `could not access file "pg_trgm_missing": No such file or directory`}, ""},
	{"control file missing, PostgreSQL 14", &pgconn.PgError{Severity: "ERROR", Code: "58P01", Message: `could not open extension control file "/usr/share/postgresql/14/extension/pg_trgm.control": No such file or directory`}, "could not open extension control file"},
}

// TestTrgmStepBuildsOnlyOverAClassItFound drives the whole step for every way
// its two statements can end. The index is built only when CREATE EXTENSION
// succeeded and the read named a schema. Each other outcome is one WARN, with
// the whole message and hint of its case and the error that caused it, and no
// build; a cancelled context is a shutdown, which logs nothing.
//
// Two of the cases were defects of the step as it was written at its call
// site: a read that failed was logged as "class not found" (its error was
// dropped), and nothing held a failed CREATE EXTENSION back from the read and
// the build.
func TestTrgmStepBuildsOnlyOverAClassItFound(t *testing.T) {
	closedPool := closedPoolError(t)
	timedOut := &pgconn.PgError{Severity: "ERROR", Code: "57014", Message: "canceling statement due to statement timeout"}
	cancelled := fmt.Errorf("acquire: %w", context.Canceled)
	type want struct {
		msg, hint string
		err       error
	}
	createFailed := func(err error) *want {
		return &want{wantTrgmCreateFailedMsg, wantTrgmCreateFailedHint, err}
	}
	readFailed := func(err error) *want { return &want{wantTrgmReadFailedMsg, wantTrgmReadFailedHint, err} }
	cases := []struct {
		name string
		db   *scriptedTrgmDB
		// wantRead is whether the catalog is read at all.
		wantRead bool
		// wantBuilt is the schema handed to the build, "" for no build.
		wantBuilt string
		// warn is the one warning, nil for none.
		warn *want
	}{
		{name: "the class is in a schema", db: &scriptedTrgmDB{schema: "public"}, wantRead: true, wantBuilt: "public"},
		// The schema is handed on as the catalog names it; the statement quotes it.
		{name: "the class is in a schema whose name needs quoting", db: &scriptedTrgmDB{schema: `odd "schema`}, wantRead: true, wantBuilt: `odd "schema`},
		{name: "the class is absent", db: &scriptedTrgmDB{readErr: pgx.ErrNoRows}, wantRead: true,
			warn: &want{wantTrgmClassAbsentMsg, wantTrgmClassAbsentHint, nil}},
		{name: "the read failed on a closed pool", db: &scriptedTrgmDB{readErr: closedPool}, wantRead: true, warn: readFailed(closedPool)},
		{name: "the read timed out", db: &scriptedTrgmDB{readErr: timedOut}, wantRead: true, warn: readFailed(timedOut)},
		{name: "the read met a deadline", db: &scriptedTrgmDB{readErr: context.DeadlineExceeded}, wantRead: true, warn: readFailed(context.DeadlineExceeded)},
		// The error decides, whatever the row holds.
		{name: "the read failed beside a schema", db: &scriptedTrgmDB{schema: "public", readErr: timedOut}, wantRead: true, warn: readFailed(timedOut)},
		{name: "the read was cancelled", db: &scriptedTrgmDB{readErr: cancelled}, wantRead: true},
		// A failed CREATE EXTENSION ends the step: no read, and no build even
		// where a read would have found the class.
		{name: "CREATE EXTENSION met a deadline", db: &scriptedTrgmDB{createErr: context.DeadlineExceeded, schema: "public"}, warn: createFailed(context.DeadlineExceeded)},
		{name: "CREATE EXTENSION was cancelled", db: &scriptedTrgmDB{createErr: cancelled, schema: "public"}},
	}
	for _, e := range pgTrgmCreateErrors {
		cases = append(cases, struct {
			name      string
			db        *scriptedTrgmDB
			wantRead  bool
			wantBuilt string
			warn      *want
		}{name: "CREATE EXTENSION failed: " + e.name, db: &scriptedTrgmDB{createErr: e.err, schema: "public"}, warn: createFailed(e.err)})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			logged, built := runTrgmStep(context.Background(), tc.db)

			if len(tc.db.execs) != 1 || tc.db.execs[0] != "CREATE EXTENSION IF NOT EXISTS pg_trgm" {
				t.Errorf("the step ran %q; want one CREATE EXTENSION IF NOT EXISTS pg_trgm", tc.db.execs)
			}
			switch {
			case !tc.wantRead && len(tc.db.reads) != 0:
				t.Errorf("the step read the catalog %d times after a failed CREATE EXTENSION; want no read", len(tc.db.reads))
			case tc.wantRead && len(tc.db.reads) != 1:
				t.Fatalf("the step read the catalog %d times; want once", len(tc.db.reads))
			case tc.wantRead:
				read := tc.db.reads[0]
				if read.sql != opclassSchemaSQL || len(read.args) != 2 || read.args[0] != "gin" || read.args[1] != "gin_trgm_ops" {
					t.Errorf("the step read with %v and\n%s\nwant (gin, gin_trgm_ops) and opclassSchemaSQL", read.args, read.sql)
				}
			}

			switch {
			case tc.wantBuilt == "" && len(built) != 0:
				t.Errorf("the step built %q; want no build", built)
			case tc.wantBuilt != "" && (len(built) != 1 || built[0] != tc.wantBuilt):
				t.Errorf("the step built over %q; want once, over the schema %q", built, tc.wantBuilt)
			}

			if tc.warn == nil {
				if len(logged) != 0 {
					t.Errorf("the step logged %+v; want nothing", logged)
				}
				return
			}
			if len(logged) != 1 {
				t.Fatalf("the step logged %d records %+v; want one", len(logged), logged)
			}
			got := logged[0]
			if got.level != slog.LevelWarn {
				t.Errorf("level = %s; want WARN (the index is for the monitor's search only: never a failed migrate)", got.level)
			}
			if got.msg != tc.warn.msg {
				t.Errorf("message =\n%s\nwant\n%s", got.msg, tc.warn.msg)
			}
			if got.hint != tc.warn.hint {
				t.Errorf("hint =\n%s\nwant\n%s", got.hint, tc.warn.hint)
			}
			if !errors.Is(got.err, tc.warn.err) || (tc.warn.err == nil && got.err != nil) {
				t.Errorf("error = %v; want %v", got.err, tc.warn.err)
			}
			wantAttrs := 2 // error, hint
			if tc.warn.err == nil {
				wantAttrs = 1
			}
			if got.attrs != wantAttrs {
				t.Errorf("the record carries %d attributes; want %d (the error where there is one, and the hint)", got.attrs, wantAttrs)
			}
		})
	}
}

// TestTrgmStepWarningsSayOnlyWhatTheyKnow reads the three warnings for what
// each may claim. A failed read knows nothing about the class or the
// extension; only the read that answered may say "not found".
func TestTrgmStepWarningsSayOnlyWhatTheyKnow(t *testing.T) {
	for _, text := range []string{wantTrgmCreateFailedMsg, wantTrgmReadFailedMsg, wantTrgmClassAbsentMsg} {
		if !strings.Contains(text, "idx_repos_owner_name_trgm") {
			t.Errorf("a warning of the step does not name the index: %s", text)
		}
	}
	failedRead := wantTrgmReadFailedMsg + " " + wantTrgmReadFailedHint
	// What a failed read cannot know: that the class is absent, that the
	// extension is not installed, or that the search has no index.
	for _, claim := range []string{"not found", "in any schema", "sequential scan", "slow", "not installed"} {
		if strings.Contains(failedRead, claim) {
			t.Errorf("the failed-read warning claims %q, which a failed read cannot know: %s", claim, failedRead)
		}
	}
	for _, said := range []string{"says nothing about whether pg_trgm is installed", "an index an earlier migrate built is untouched", "re-run migrate"} {
		if !strings.Contains(failedRead, said) {
			t.Errorf("the failed-read warning no longer says %q: %s", said, failedRead)
		}
	}
	// Every hint ends in what to do.
	for _, hint := range []string{wantTrgmCreateFailedHint, wantTrgmReadFailedHint, wantTrgmClassAbsentHint} {
		if !strings.HasSuffix(hint, "re-run migrate") {
			t.Errorf("a hint does not end in \"re-run migrate\": %s", hint)
		}
	}
}

// trgmLogLines runs fn with a logger of the kind serve and migrate use (the
// text handler) and returns the lines it wrote.
func trgmLogLines(fn func(*slog.Logger)) []string {
	var buf bytes.Buffer
	fn(slog.New(slog.NewTextHandler(&buf, nil)))
	out := strings.TrimRight(buf.String(), "\n")
	if out == "" {
		return nil
	}
	return strings.Split(out, "\n")
}

// splitTrgmCreateLine cuts the warning into its error= and hint= parts.
func splitTrgmCreateLine(t *testing.T, line string) (errPart, hintPart string) {
	t.Helper()
	e, h := strings.Index(line, " error="), strings.Index(line, " hint=")
	if e < 0 || h < e {
		t.Fatalf("the line has no error= part followed by a hint= part: %s", line)
	}
	return line[e:h], line[h:]
}

// TestPgTrgmCreateFailureHintQuotesRealErrors pins what the troubleshooting
// guide tells the reader of this warning: the phrases the hint quotes are
// parts of real errors, as the log's text handler writes them. The handler
// escapes a double quote inside a value, so a phrase with one in it would
// never be found in the log. The lines are the step's own, through the
// handler serve and migrate log with.
func TestPgTrgmCreateFailureHintQuotesRealErrors(t *testing.T) {
	var errParts []string
	var hint string
	for _, tc := range pgTrgmCreateErrors {
		lines := trgmLogLines(func(l *slog.Logger) {
			migrateReposTrgmIndex(context.Background(), &scriptedTrgmDB{createErr: tc.err}, l, func(string) {
				t.Errorf("%s: the step built the index after a failed CREATE EXTENSION", tc.name)
			})
		})
		if len(lines) != 1 || !strings.Contains(lines[0], "level=WARN") || !strings.Contains(lines[0], "failed to create pg_trgm extension") {
			t.Fatalf("%s: logged %q; want one WARN \"failed to create pg_trgm extension\"", tc.name, lines)
		}
		errPart, hintPart := splitTrgmCreateLine(t, lines[0])
		errParts = append(errParts, errPart)
		hint = hintPart
		// pgx ends the error with the code, in every language of the server.
		if !strings.Contains(errPart, "(SQLSTATE "+tc.err.Code+")") {
			t.Errorf("%s: the error part does not end in its SQLSTATE: %s", tc.name, errPart)
		}
		if tc.phrase != "" && !strings.Contains(errPart, tc.phrase) {
			t.Errorf("%s: the error part does not hold %q: %s", tc.name, tc.phrase, errPart)
		}
	}
	// The handler's escaping, which is why no phrase may hold a quote.
	if !strings.Contains(errParts[0], `extension \"pg_trgm\" is not available`) {
		t.Errorf("the text handler no longer escapes the quotes of the error: %s", errParts[0])
	}

	phrases := regexp.MustCompile(`'([^']+)'`).FindAllStringSubmatch(hint, -1)
	if len(phrases) < 5 {
		t.Fatalf("the hint quotes %d phrases; want the five it names (an apostrophe in the hint's own words breaks the pairs): %s", len(phrases), hint)
	}
	for _, m := range phrases {
		phrase := m[1]
		if strings.Contains(phrase, `"`) {
			t.Errorf("the hint quotes %q, which holds a double quote: the log escapes it, and a search for the phrase finds nothing", phrase)
		}
		found := false
		for _, errPart := range errParts {
			found = found || strings.Contains(errPart, phrase)
		}
		if !found {
			t.Errorf("the hint quotes %q, which is in none of PostgreSQL's errors above", phrase)
		}
	}
	// The hint repeats phrases of several cases, so the whole line of ANY
	// case matches them: the guide says to read the error= part.
	for _, tc := range pgTrgmCreateErrors[:3] {
		if !strings.Contains(hint, "'"+tc.phrase+"'") {
			t.Errorf("the hint no longer quotes %q", tc.phrase)
		}
	}
}

// catalogRelationRE finds the relation after each FROM and JOIN of a
// statement.
var catalogRelationRE = regexp.MustCompile(`(?i)\b(?:FROM|JOIN)\s+([\w.]+)`)

// TestMigrateCatalogReadsNameTheCatalogSchema: the catalog reads of the
// pg_trgm step and of the index helper name every table with its schema. A
// bare pg_class is looked up through the session's search_path, and a
// search_path that lists another schema ahead of pg_catalog lets a table of
// the same name there stand in for the catalog's.
// TestMigrateCatalogReadsSurviveAShadowingSchema runs them against such a
// search_path.
func TestMigrateCatalogReadsNameTheCatalogSchema(t *testing.T) {
	for _, tc := range []struct {
		name, sql string
		relations int
	}{
		{"opclassSchemaSQL", opclassSchemaSQL, 3},
		{"invalidIndexLeftoverSQL", invalidIndexLeftoverSQL, 3},
		{"expressionIndexWithoutStatisticsSQL", expressionIndexWithoutStatisticsSQL, 6},
	} {
		found := catalogRelationRE.FindAllStringSubmatch(tc.sql, -1)
		if len(found) != tc.relations {
			t.Errorf("%s reads %d relations; want %d (the test must see every one): %q", tc.name, len(found), tc.relations, found)
		}
		for _, m := range found {
			if !strings.HasPrefix(m[1], "pg_catalog.") {
				t.Errorf("%s reads %s without its schema; want pg_catalog.%s", tc.name, m[1], m[1])
			}
		}
	}
}

// TestGinTrgmOpsSchemaAgainstTheCatalog (AVELOXIS_TEST_DB) asks a real
// catalog. The package's database is migrated, so pg_trgm is installed in it:
// both of its trigram classes are found under their own access method only,
// and a class no extension defines is absent with no error.
func TestGinTrgmOpsSchemaAgainstTheCatalog(t *testing.T) {
	store, ctx := openSR5Store(t)

	// The schema the catalog itself names for the class, read another way.
	var want string
	if err := store.pool.QueryRow(ctx, `
		SELECT oc.opcnamespace::regnamespace::text
		FROM pg_opclass oc
		WHERE oc.opcname = 'gin_trgm_ops'`).Scan(&want); err != nil {
		t.Fatalf("read the schema of gin_trgm_ops: %v (the migrate installs pg_trgm)", err)
	}
	got, err := ginTrgmOpsSchema(ctx, store.pool)
	if err != nil {
		t.Fatalf("ginTrgmOpsSchema: %v", err)
	}
	// regnamespace quotes a name that needs it; the function returns it bare.
	if got == "" || quoteIdent(got) != quoteIdent(strings.Trim(want, `"`)) {
		t.Errorf("ginTrgmOpsSchema = %q; the catalog says %q", got, want)
	}

	for _, tc := range []struct {
		method, opclass string
		present         bool
	}{
		{"gin", "gin_trgm_ops", true},
		{"gist", "gist_trgm_ops", true},
		// The class of one access method is not found under the other.
		{"gist", "gin_trgm_ops", false},
		{"gin", "gist_trgm_ops", false},
		// No extension defines this one.
		{"gin", "aveloxis_no_such_opclass", false},
	} {
		schema, err := opclassSchema(ctx, store.pool, tc.method, tc.opclass)
		if err != nil {
			t.Errorf("opclassSchema(%s, %s): error = %v; an absent class is not an error", tc.method, tc.opclass, err)
		}
		if (schema != "") != tc.present {
			t.Errorf("opclassSchema(%s, %s) = %q; want present = %v", tc.method, tc.opclass, schema, tc.present)
		}
	}

	// On a live pool a cancelled context is still a failed read.
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if schema, err := ginTrgmOpsSchema(canceled, store.pool); !errors.Is(err, context.Canceled) || schema != "" {
		t.Errorf("ginTrgmOpsSchema under a cancelled context = (%q, %v); want (\"\", context.Canceled)", schema, err)
	}
}

// repoSearchIndex is the index the pg_trgm step builds.
const repoSearchIndex = "idx_repos_owner_name_trgm"

// repoSearchIndexState is what the catalog holds of the index.
type repoSearchIndexState struct {
	oid   uint32
	valid bool
	def   string
}

// readRepoSearchIndex reads the index from the catalog; ok is false when
// there is none.
func readRepoSearchIndex(t *testing.T, ctx context.Context, q lockQuerier) (state repoSearchIndexState, ok bool) {
	t.Helper()
	err := q.QueryRow(ctx, `
		SELECT c.oid, i.indisvalid, pg_get_indexdef(c.oid)
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class c ON c.oid = i.indexrelid
		JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname = 'aveloxis_data' AND c.relname = $1`, repoSearchIndex).Scan(&state.oid, &state.valid, &state.def)
	if errors.Is(err, pgx.ErrNoRows) {
		return repoSearchIndexState{}, false
	}
	if err != nil {
		t.Fatalf("reading %s: %v", repoSearchIndex, err)
	}
	return state, true
}

// TestTheMigrateBuildsTheRepoSearchIndex (AVELOXIS_TEST_DB) runs the step
// where the migrate calls it, on the package's database: stage 4 builds the
// index on a database that lacks it, over the operator class in the schema
// the catalog names, logs no warning about it, and leaves an index that is
// there alone. (TestRunMigrationsOnFreshDB builds it on an empty database.)
func TestTheMigrateBuildsTheRepoSearchIndex(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	stage := func() []string {
		t.Helper()
		var errs []error
		lines := trgmLogLines(func(l *slog.Logger) { migrateStage4DedupAndIndexes(ctx, store, l, &errs) })
		if len(errs) > 0 {
			t.Fatalf("the migrate's stage failed: %v", errs)
		}
		return lines
	}
	// Whatever happens below, the package's other tests find the index.
	t.Cleanup(func() {
		if _, ok := readRepoSearchIndex(t, ctx, store.pool); !ok {
			stage()
		}
	})

	// The package's database was migrated before any test ran.
	built, ok := readRepoSearchIndex(t, ctx, store.pool)
	if !ok || !built.valid {
		t.Fatalf("the migrate did not build a valid %s (present=%v valid=%v)", repoSearchIndex, ok, built.valid)
	}
	schema, err := ginTrgmOpsSchema(ctx, store.pool)
	if err != nil || schema == "" {
		t.Fatalf("ginTrgmOpsSchema = (%q, %v); the migrate installs pg_trgm", schema, err)
	}

	// A database that lacks it: the migrate builds it.
	if _, err := store.pool.Exec(ctx, `DROP INDEX aveloxis_data.`+repoSearchIndex); err != nil {
		t.Fatalf("dropping the index: %v", err)
	}
	for _, line := range stage() {
		if strings.Contains(line, "trgm") && !strings.Contains(line, "level=INFO") {
			t.Errorf("the stage that built the index logged about it: %s", line)
		}
	}
	rebuilt, ok := readRepoSearchIndex(t, ctx, store.pool)
	if !ok || !rebuilt.valid {
		t.Fatalf("after a migrate of a database without the index: present=%v valid=%v", ok, rebuilt.valid)
	}
	// What PostgreSQL 18 prints for the definition, with pg_trgm in the
	// schema aveloxis_data:
	//   CREATE INDEX idx_repos_owner_name_trgm ON aveloxis_data.repos USING gin
	//   ((((repo_owner || '/'::text) || repo_name)) aveloxis_data.gin_trgm_ops)
	// It prints the class without its schema when that schema is on the
	// search_path of the session that asks.
	const wantExpr = "ON aveloxis_data.repos USING gin ((((repo_owner || '/'::text) || repo_name)) "
	if !strings.Contains(rebuilt.def, wantExpr+"gin_trgm_ops)") && !strings.Contains(rebuilt.def, wantExpr+quoteIdent(schema)+".gin_trgm_ops)") &&
		!strings.Contains(rebuilt.def, wantExpr+schema+".gin_trgm_ops)") {
		t.Errorf("the rebuilt index is %s; want a gin index on the owner/name expression with the gin_trgm_ops class of schema %s", rebuilt.def, schema)
	}
	// A database that has it: the migrate leaves it alone.
	stage()
	again, ok := readRepoSearchIndex(t, ctx, store.pool)
	if !ok || again.oid != rebuilt.oid || !again.valid {
		t.Fatalf("a second migrate replaced the index: present=%v, oid %d then %d, valid=%v", ok, rebuilt.oid, again.oid, again.valid)
	}
}

// expiredRead is a database whose reads run under a deadline that has
// passed: the statement is the step's own, sent to the real pool, and the
// error is the one pgx gives for it.
type expiredRead struct{ trgmStepDB }

func (d expiredRead) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	expired, cancel := context.WithDeadline(ctx, time.Now().Add(-time.Second))
	defer cancel()
	return d.trgmStepDB.QueryRow(expired, sql, args...)
}

// TestTrgmStepOnADatabaseOfItsOwn (AVELOXIS_TEST_DB) runs the whole step
// against a real server, on a database created empty for it, through each of
// its outcomes:
//
//   - A database that never had the extension: the step installs it, finds
//     the class in the schema the catalog names, and its statement builds a
//     valid index.
//   - A read that fails: the warning carries the driver's error, nothing is
//     built, and the index that is there is untouched.
//   - A stop: nothing is logged and nothing is built.
//   - The extension registered and its operator class gone (the state the
//     "not found" warning names), made inside a transaction that is rolled
//     back: CREATE EXTENSION reports success, the catalog answers with no
//     row, and the step warns and builds nothing.
func TestTrgmStepOnADatabaseOfItsOwn(t *testing.T) {
	base := os.Getenv("AVELOXIS_TEST_DB")
	if base == "" {
		t.Skip("AVELOXIS_TEST_DB not set — skipping integration test")
	}
	ctx := context.Background()
	store, err := NewPostgresStore(ctx, emptyTestDatabase(t, ctx, base), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("NewPostgresStore: %v", err)
	}
	t.Cleanup(store.Close)
	// The table the index is on, as the base schema declares its two columns.
	mustExecRetry(ctx, t, store, `CREATE SCHEMA aveloxis_data`)
	mustExecRetry(ctx, t, store, `CREATE TABLE aveloxis_data.repos (repo_id BIGSERIAL PRIMARY KEY, repo_owner TEXT, repo_name TEXT)`)
	mustExecRetry(ctx, t, store, `INSERT INTO aveloxis_data.repos (repo_owner, repo_name) VALUES ('aveloxis', 'aveloxis'), ('chaoss', 'augur')`)

	var installed int
	if err := store.pool.QueryRow(ctx, `SELECT count(*) FROM pg_catalog.pg_extension WHERE extname = 'pg_trgm'`).Scan(&installed); err != nil {
		t.Fatal(err)
	}
	if installed != 0 {
		// The cluster's template database carries the extension. The step is
		// then run on a database that has it, which the package's own
		// database already is; say so instead of passing as if it were new.
		t.Logf("pg_trgm is already in a newly created database (the cluster's template has it): the step does not install it here")
	}

	// run is the step as the migrate calls it, over db, with the real build.
	run := func(stepCtx context.Context, db trgmStepDB) (lines []string, built []string, errs []error) {
		t.Helper()
		lines = trgmLogLines(func(l *slog.Logger) {
			migrateReposTrgmIndex(stepCtx, db, l, func(schema string) {
				built = append(built, schema)
				execCreateIndexConcurrently(ctx, store, l, &errs, "aveloxis_data", repoSearchIndex, reposTrgmIndexSQL(schema))
			})
		})
		return lines, built, errs
	}
	warnings := func(lines []string) (out []string) {
		for _, l := range lines {
			if !strings.Contains(l, "level=INFO") {
				out = append(out, l)
			}
		}
		return out
	}

	// Installs, finds, builds.
	lines, built, errs := run(ctx, store.pool)
	if len(errs) > 0 || len(warnings(lines)) > 0 || len(built) != 1 {
		t.Fatalf("the step on a new database: built %q, errors %v, logged %q; want one build and no warning", built, errs, lines)
	}
	var schema string
	if err := store.pool.QueryRow(ctx, `
		SELECT n.nspname FROM pg_catalog.pg_extension e JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
		WHERE e.extname = 'pg_trgm'`).Scan(&schema); err != nil {
		t.Fatalf("the step did not install pg_trgm: %v", err)
	}
	if built[0] != schema {
		t.Errorf("the step built over the schema %q; want %q, where the catalog says pg_trgm is", built[0], schema)
	}
	first, ok := readRepoSearchIndex(t, ctx, store.pool)
	if !ok || !first.valid || !strings.Contains(first.def, "gin_trgm_ops") {
		t.Fatalf("the index after the step: present=%v valid=%v definition %s", ok, first.valid, first.def)
	}

	// A read that fails.
	lines, built, errs = run(ctx, expiredRead{store.pool})
	if len(built) != 0 || len(errs) != 0 {
		t.Errorf("the step built %q (errors %v) after a failed read; want no build", built, errs)
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "level=WARN") || !strings.Contains(lines[0], wantTrgmReadFailedMsg) ||
		!strings.Contains(lines[0], "context deadline exceeded") {
		t.Errorf("the step logged %q after a read past its deadline; want one WARN %q with the driver's error", lines, wantTrgmReadFailedMsg)
	}
	if after, ok := readRepoSearchIndex(t, ctx, store.pool); !ok || after != first {
		t.Errorf("a failed read changed the index: %+v, was %+v", after, first)
	}

	// A stop.
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	if lines, built, errs = run(stopped, store.pool); len(lines) != 0 || len(built) != 0 || len(errs) != 0 {
		t.Errorf("the step under a cancelled context logged %q, built %q, errors %v; want nothing", lines, built, errs)
	}

	// The extension registered, its operator class gone.
	tx, err := store.pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	mustTx(t, tx, `ALTER EXTENSION pg_trgm DROP OPERATOR CLASS `+quoteIdent(schema)+`.gin_trgm_ops USING gin`)
	// CASCADE takes the index built above with it, inside the transaction.
	mustTx(t, tx, `DROP OPERATOR CLASS `+quoteIdent(schema)+`.gin_trgm_ops USING gin CASCADE`)
	built = nil
	lines = trgmLogLines(func(l *slog.Logger) {
		migrateReposTrgmIndex(ctx, tx, l, func(schema string) { built = append(built, schema) })
	})
	if len(built) != 0 {
		t.Errorf("the step built %q with no gin_trgm_ops class in the catalog; want no build", built)
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "level=WARN") || !strings.Contains(lines[0], wantTrgmClassAbsentMsg) || strings.Contains(lines[0], " error=") {
		t.Errorf("the step logged %q with the extension registered and its class gone; want one WARN %q with no error", lines, wantTrgmClassAbsentMsg)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatalf("rolling back: %v", err)
	}
	if after, ok := readRepoSearchIndex(t, ctx, store.pool); !ok || after != first {
		t.Errorf("after the rollback the index is %+v; want %+v", after, first)
	}
}

// TestMigrateCatalogReadsSurviveAShadowingSchema (AVELOXIS_TEST_DB): the
// pg_trgm step and the index helper do their work for a session whose
// search_path lists another schema ahead of pg_catalog, with tables in it
// named like the catalog's. Their reads name pg_catalog, so those tables are
// never read.
//
// The session is a second pool on the package's database with that
// search_path. First the premise: on it, a bare pg_opclass is the shadowing
// table. Then the whole step with the real index helper: it finds the class,
// and the helper's probes (an INVALID leftover; missing statistics of an
// expression index) answer without an error.
func TestMigrateCatalogReadsSurviveAShadowingSchema(t *testing.T) {
	store, ctx := v0251Connect(t)
	t.Cleanup(store.Close)
	shadow := fmt.Sprintf("zz_shadow_%d", time.Now().UnixNano())
	mustExecRetry(ctx, t, store, `CREATE SCHEMA `+shadow)
	t.Cleanup(func() {
		cctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		cleanupExecRetry(cctx, store, `DROP SCHEMA IF EXISTS `+shadow+` CASCADE`)
	})
	for _, table := range []string{"pg_opclass", "pg_am", "pg_namespace", "pg_index", "pg_class", "pg_stats"} {
		mustExecRetry(ctx, t, store, `CREATE TABLE `+shadow+`.`+table+` (shadow_only INT)`)
	}

	dsn, err := url.Parse(os.Getenv("AVELOXIS_TEST_DB"))
	if err != nil {
		t.Fatal("AVELOXIS_TEST_DB does not parse as a URL")
	}
	q := dsn.Query()
	q.Set("search_path", shadow+",pg_catalog,public")
	dsn.RawQuery = q.Encode()
	shadowed, err := NewPostgresStore(ctx, dsn.String(), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatalf("a store with the shadowing search_path: %v", err)
	}
	t.Cleanup(shadowed.Close)

	// The premise: a bare catalog name is the shadowing table on this pool.
	var opclasses, real int
	if err := shadowed.pool.QueryRow(ctx, `SELECT (SELECT count(*) FROM pg_opclass), (SELECT count(*) FROM pg_catalog.pg_opclass)`).Scan(&opclasses, &real); err != nil {
		t.Fatal(err)
	}
	if opclasses != 0 || real == 0 {
		t.Fatalf("a bare pg_opclass has %d rows and pg_catalog.pg_opclass %d on the shadowed pool; want 0 (the empty shadowing table) and many: the search_path did not take", opclasses, real)
	}

	want, err := ginTrgmOpsSchema(ctx, store.pool)
	if err != nil || want == "" {
		t.Fatalf("ginTrgmOpsSchema on the package's own pool = (%q, %v)", want, err)
	}
	before, ok := readRepoSearchIndex(t, ctx, store.pool)
	if !ok || !before.valid {
		t.Fatalf("the package's database has no valid %s", repoSearchIndex)
	}

	var built []string
	var errs []error
	lines := trgmLogLines(func(l *slog.Logger) {
		migrateReposTrgmIndex(ctx, shadowed.pool, l, func(schema string) {
			built = append(built, schema)
			execCreateIndexConcurrently(ctx, shadowed, l, &errs, "aveloxis_data", repoSearchIndex, reposTrgmIndexSQL(schema))
		})
	})
	if len(errs) > 0 {
		t.Errorf("the index helper failed under the shadowing search_path: %v", errs)
	}
	for _, l := range lines {
		if !strings.Contains(l, "level=INFO") {
			t.Errorf("the step logged under the shadowing search_path: %s", l)
		}
	}
	if len(built) != 1 || built[0] != want {
		t.Errorf("the step built over %q under the shadowing search_path; want once, over the schema %s", built, want)
	}
	// The probe of an index on an expression, which this index is.
	if _, _, err := expressionIndexTableWithoutStatistics(ctx, shadowed, "aveloxis_data", repoSearchIndex); err != nil {
		t.Errorf("expressionIndexTableWithoutStatistics under the shadowing search_path: %v", err)
	}
	if after, ok := readRepoSearchIndex(t, ctx, store.pool); !ok || after != before {
		t.Errorf("the index changed: %+v, was %+v", after, before)
	}
}
