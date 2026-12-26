// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"context"
	"errors"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/aveloxis/aveloxis/internal/db"
)

// TestMigrateFirstSignalCancelsTheStatementOnTheServer (AVELOXIS_TEST_DB):
// `aveloxis migrate`, stopped by its first signal while a statement is
// running on the server, cancels that statement there and ends as a stopped
// migration: the one WARN, nothing at ERROR, a non-zero exit, the one line on
// the terminal, no schema stamp, and no backend left behind. The migrate
// after it completes.
//
// The statement is the one a stop costs most in: the batch that drops and
// re-creates the 8Knot materialized views. It is made to wait part-way by a
// lock this test holds on a stand-in for one of the views, so the earlier
// views of the batch have been created when the stop arrives. The batch is
// one transaction on the server: after the stop none of them exists, and
// the stand-in is as it was.
func TestMigrateFirstSignalCancelsTheStatementOnTheServer(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("AVELOXIS_TEST_DB not set")
	}
	dbc, redact := testDatabaseConfig(t, dsn)
	cfgPath := writeTestConfig(t, dbc)
	restoreOutboundPolicy(t) // the command loads the configuration
	bg := context.Background()

	connect := func() *pgx.Conn {
		t.Helper()
		c, err := db.OpenConn(bg, dsn)
		if err != nil {
			t.Fatalf("connect: %s", redact(err.Error()))
		}
		t.Cleanup(func() { _ = c.Close(context.Background()) })
		return c
	}
	watch, holder := connect(), connect()

	// The stand-in: the seventeenth of the batch's views, as a materialized
	// view, so the batch's own DROP MATERIALIZED VIEW applies to it.
	const standIn = "explorer_repo_languages"
	const firstView = "api_get_all_repo_prs"
	matviews := func() []string {
		t.Helper()
		rows, err := watch.Query(bg, `SELECT matviewname::text FROM pg_matviews WHERE schemaname = 'aveloxis_data' ORDER BY 1`)
		if err != nil {
			t.Fatal(err)
		}
		names, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	for _, name := range matviews() {
		if name == standIn || name == firstView {
			t.Fatalf("this package's database already has the 8Knot view %s; the test needs a database without that set", name)
		}
	}
	t.Cleanup(func() {
		// The lock first, then the stand-in: the database is left without
		// the 8Knot views, as it was.
		_, _ = holder.Exec(context.Background(), `ROLLBACK`)
		_, _ = watch.Exec(context.Background(), `DROP MATERIALIZED VIEW IF EXISTS aveloxis_data.`+standIn)
	})
	if _, err := watch.Exec(bg, `CREATE MATERIALIZED VIEW aveloxis_data.`+standIn+` AS SELECT 1 AS stand_in`); err != nil {
		t.Fatal(err)
	}
	var standInOID uint32
	if err := watch.QueryRow(bg, `SELECT 'aveloxis_data.`+standIn+`'::regclass::oid`).Scan(&standInOID); err != nil {
		t.Fatal(err)
	}
	// A reader's lock, held until the cleanup: the batch's DROP waits on it.
	var one int
	if _, err := holder.Exec(bg, `BEGIN`); err != nil {
		t.Fatal(err)
	}
	if err := holder.QueryRow(bg, `SELECT stand_in FROM aveloxis_data.`+standIn).Scan(&one); err != nil {
		t.Fatal(err)
	}

	readStamp := func() (version string, at time.Time) {
		t.Helper()
		if err := watch.QueryRow(bg, `SELECT schema_version, migrated_at FROM aveloxis_ops.schema_meta WHERE id`).Scan(&version, &at); err != nil {
			t.Fatalf("read the schema stamp: %v", err)
		}
		return version, at
	}
	versionBefore, atBefore := readStamp()
	viewsBefore := matviews()

	// The command logs to the process's standard error: a file stands in
	// for it while the two migrations run.
	logFile, err := os.CreateTemp(t.TempDir(), "migrate-*.log")
	if err != nil {
		t.Fatal(err)
	}
	realStderr := os.Stderr
	os.Stderr = logFile
	restored := false
	restoreStderr := func() {
		if !restored {
			os.Stderr, restored = realStderr, true
		}
	}
	defer restoreStderr()

	deliver, _ := fakeMigrateSignals(t)
	cmd := migrateCmd(&cfgPath)
	var terminal lockedBuffer
	cmd.SetErr(&terminal)
	result := make(chan error, 1)
	go func() { result <- cmd.RunE(cmd, nil) }()

	// Wait until the migration's backend waits for the stand-in.
	var waiter uint32
	for deadline := time.Now().Add(3 * time.Minute); waiter == 0; time.Sleep(50 * time.Millisecond) {
		select {
		case err := <-result:
			restoreStderr()
			t.Fatalf("the migration ended before it reached the views: %v", err)
		default:
		}
		if time.Now().After(deadline) {
			_, _ = holder.Exec(bg, `ROLLBACK`)
			<-result
			restoreStderr()
			t.Fatal("the migration never waited on the stand-in view")
		}
		err := watch.QueryRow(bg, `
			SELECT a.pid FROM pg_stat_activity a JOIN pg_locks l ON l.pid = a.pid
			WHERE a.datname = current_database() AND a.application_name = 'aveloxis-migrate'
			  AND l.locktype = 'relation' AND l.relation = $1 AND NOT l.granted
			LIMIT 1`, standInOID).Scan(&waiter)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			t.Fatal(err)
		}
	}
	// The batch is part-way: its transaction holds the locks of the views
	// it has created so far.
	var held int
	if err := watch.QueryRow(bg, `SELECT count(*) FROM pg_locks WHERE pid = $1 AND locktype = 'relation' AND granted AND mode = 'AccessExclusiveLock'`, waiter).Scan(&held); err != nil {
		t.Fatal(err)
	}
	if held == 0 {
		t.Error("the waiting batch has created no view yet: this test is about a stop part-way through it")
	}

	deliver()
	var runErr error
	select {
	case runErr = <-result:
	case <-time.After(30 * time.Second):
		_, _ = holder.Exec(bg, `ROLLBACK`)
		<-result
		restoreStderr()
		t.Fatal("the migrate did not return within 30s of the stop: its statement was still waiting on the server")
	}
	restoreStderr()

	if !errors.Is(runErr, context.Canceled) || runErr == nil || !strings.Contains(runErr.Error(), "schema migration stopped before it finished") {
		t.Errorf("the stopped migrate returned %v; want the stopped-migration error, which is context.Canceled", runErr)
	}
	if runErr != nil && exitCodeFor(runErr) != 1 {
		t.Errorf("the stopped migrate exits %d; want 1", exitCodeFor(runErr))
	}
	if got, want := terminal.String(), migrateStopNotice+"\n"; got != want {
		t.Errorf("the terminal got\n%q\nwant the one stop line\n%q", got, want)
	}

	// No backend of the migrate is left, while the lock its statement
	// waited for is still held: the statement was cancelled, not answered.
	if err := holder.QueryRow(bg, `SELECT stand_in FROM aveloxis_data.`+standIn).Scan(&one); err != nil {
		t.Fatalf("the lock holder's transaction is no longer open: %v", err)
	}
	left := -1
	for deadline := time.Now().Add(20 * time.Second); left != 0 && time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if err := watch.QueryRow(bg, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND application_name = 'aveloxis-migrate'`).Scan(&left); err != nil {
			t.Fatal(err)
		}
	}
	if left != 0 {
		t.Errorf("%d backend(s) of the stopped migrate are still on the server", left)
	}

	logged, err := os.ReadFile(logFile.Name())
	if err != nil {
		t.Fatal(err)
	}
	stops := 0
	for _, line := range strings.Split(string(logged), "\n") {
		if strings.Contains(line, "schema migration stopped before it finished") {
			stops++
			if !strings.Contains(line, "level=WARN") {
				t.Errorf("the stop line is not a WARN: %.200s", line)
			}
		}
		if strings.Contains(line, "level=ERROR") {
			t.Errorf("a stopped migrate logged at ERROR: %.300s", line)
		}
	}
	if stops != 1 {
		t.Errorf("the stopped migrate logged its stop line %d times; want once. The log:\n%.2000s", stops, logged)
	}
	if !strings.Contains(string(logged), "running schema migrations") {
		t.Errorf("the log file does not hold the migration's lines; nothing was checked:\n%.500s", logged)
	}

	if v, at := readStamp(); v != versionBefore || !at.Equal(atBefore) {
		t.Errorf("the stopped migrate stamped the schema: %s at %s, was %s at %s", v, at, versionBefore, atBefore)
	}
	// The views: the batch's transaction was rolled back whole.
	if after := matviews(); !reflect.DeepEqual(after, viewsBefore) {
		t.Errorf("materialized views after the stop: %v\nbefore the migrate: %v\nwant the same set: a stopped batch leaves no part of itself", after, viewsBefore)
	}
	var oidAfter uint32
	if err := watch.QueryRow(bg, `SELECT 'aveloxis_data.`+standIn+`'::regclass::oid`).Scan(&oidAfter); err != nil || oidAfter != standInOID {
		t.Errorf("the stand-in view was replaced or dropped (oid %d, was %d, error %v)", oidAfter, standInOID, err)
	}

	// The lock is released and the stand-in removed; the next migrate
	// completes and stamps. It skips the 8Knot views, so this package's
	// database stays without them.
	if _, err := holder.Exec(bg, `ROLLBACK`); err != nil {
		t.Fatal(err)
	}
	if _, err := watch.Exec(bg, `DROP MATERIALIZED VIEW aveloxis_data.`+standIn); err != nil {
		t.Fatal(err)
	}
	fakeMigrateSignals(t)
	next := migrateCmd(&cfgPath)
	var nextTerminal lockedBuffer
	next.SetErr(&nextTerminal)
	if err := next.Flags().Set("skip-views", "true"); err != nil {
		t.Fatal(err)
	}
	os.Stderr = logFile
	err = next.RunE(next, nil)
	os.Stderr = realStderr
	if err != nil {
		t.Fatalf("the migrate after the stopped one failed: %s", redact(err.Error()))
	}
	if got := nextTerminal.String(); got != "" {
		t.Errorf("a migrate that was not stopped printed %q", got)
	}
	if _, at := readStamp(); !at.After(atBefore) {
		t.Errorf("the migrate after the stopped one did not stamp the schema (stamp still %s)", atBefore)
	}
}
