// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/pidfile"
	"github.com/aveloxis/aveloxis/internal/srctest"
)

// `aveloxis run-scorecard` and the database it writes to: the migration
// check it makes once, and the collection cycle it hands each run.

// run-scorecard does not migrate, and every run writes: a result to the
// scorecard tables, and a run that ended at its time limit to the count on
// the repository's row. On a database behind this binary it refuses once,
// right after it opens the store: before it loads keys, lists the backlog or
// runs a repository.
func TestRunScorecardRefusesAnUnmigratedSchemaFirst(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func runRunScorecard("))
	opened := strings.Index(body, "db.NewPostgresStore(")
	if opened < 0 {
		t.Fatal("run-scorecard's store is not opened with db.NewPostgresStore in runRunScorecard: re-anchor this pin")
	}
	gate := regexp.MustCompile(`\n\tif err := store\.RequireMigrated\(ctx\); err != nil \{\s*return err\s*\}`).FindStringIndex(body)
	if gate == nil {
		t.Fatal("runRunScorecard has no top-level `if err := store.RequireMigrated(ctx); err != nil { return err }`: on an unmigrated database every repository's run would end in a refused write")
	}
	if gate[0] < opened {
		t.Errorf("the migration check (at %d) must follow the store's opening (at %d)", gate[0], opened)
	}
	for _, later := range []string{"loadKeys(", "store.ListScorecardBacklog(", "collector.RunScorecard("} {
		at := strings.Index(body, later)
		if at < 0 {
			t.Fatalf("%s is not in runRunScorecard: re-anchor this pin", later)
		}
		if at < gate[1] {
			t.Errorf("%s (at %d) runs before the migration check (ends at %d)", later, at, gate[1])
		}
	}
}

// The check, run: on the package's test database with the stamp behind this
// binary, run-scorecard returns ErrSchemaNotMigrated with the message that
// names the deploy steps, and gives its pidfile back.
func TestRunScorecardRefusesAnUnmigratedDatabase(t *testing.T) {
	dsn := os.Getenv("AVELOXIS_TEST_DB")
	if dsn == "" {
		t.Skip("integration: set AVELOXIS_TEST_DB to run")
	}
	isolateHome(t)
	restoreOutboundPolicy(t) // runRunScorecard runs loadConfig
	// Nothing may run should the check ever be lost: with no scorecard on
	// PATH a run is skipped as not installed.
	t.Setenv("PATH", t.TempDir())
	dbc, redact := testDatabaseConfig(t, dsn)
	cfgPath := writeTestConfig(t, dbc)

	ctx := context.Background()
	store, err := db.NewPostgresStore(ctx, dsn, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(redact(err.Error()))
	}
	t.Cleanup(store.Close)
	var original string
	if err := store.Pool().QueryRow(ctx, `SELECT schema_version FROM aveloxis_ops.schema_meta WHERE id = TRUE`).Scan(&original); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		// Restored with retries and reported: a deadlock victim is retried.
		var rerr error
		for attempt := 0; attempt < 5; attempt++ {
			if _, rerr = store.Pool().Exec(context.Background(), `UPDATE aveloxis_ops.schema_meta SET schema_version = $1 WHERE id = TRUE`, original); rerr == nil {
				return
			}
			time.Sleep(time.Duration(attempt+1) * 50 * time.Millisecond)
		}
		t.Errorf("restore the schema stamp %q: %v", original, rerr)
	})

	// On the migrated database the command gets past the check: whatever it
	// answers (no keys in a test database, or an empty backlog), it is not
	// the refusal.
	if err := runRunScorecard(cfgPath, 1, 0, 1); errors.Is(err, db.ErrSchemaNotMigrated) {
		t.Fatalf("run-scorecard refused a migrated database: %s", redact(err.Error()))
	}

	if _, err := store.Pool().Exec(ctx, `UPDATE aveloxis_ops.schema_meta SET schema_version = '0.29.139' WHERE id = TRUE`); err != nil {
		t.Fatal(err)
	}
	err = runRunScorecard(cfgPath, 1, 0, 1)
	if !errors.Is(err, db.ErrSchemaNotMigrated) {
		shown := "<nil>"
		if err != nil {
			shown = redact(err.Error())
		}
		t.Fatalf("run-scorecard on an unmigrated database = %s, want ErrSchemaNotMigrated", shown)
	}
	for _, want := range []string{"schema 0.29.139", "binary " + db.ToolVersion, db.DeployStepsAdvice, "nothing was written"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal lacks %q: %s", want, redact(err.Error()))
		}
	}
	if _, statErr := os.Stat(pidfile.Path("run-scorecard")); !os.IsNotExist(statErr) {
		t.Errorf("a refused run left its pidfile behind (stat: %v)", statErr)
	}
}

// The options of one run carry the collection cycle the configuration sets
// (collection.days_until_recollect, a day when unset), and everything they
// carried before it.
func TestRunScorecardOptionsCarryTheCollectionCycle(t *testing.T) {
	for _, tc := range []struct {
		name string
		cfg  string
		want collector.ScorecardOptions
	}{
		{"nothing configured: a cycle of a day, the default time limit, public GitHub", `{}`,
			collector.ScorecardOptions{Timeout: 15 * time.Minute, APIBaseURL: "https://api.github.com", CollectionCycle: 24 * time.Hour}},
		{"a cycle of seven days", `{"collection": {"days_until_recollect": 7, "scorecard_timeout_minutes": 4}}`,
			collector.ScorecardOptions{Timeout: 4 * time.Minute, APIBaseURL: "https://api.github.com", CollectionCycle: 7 * 24 * time.Hour}},
		{"a cycle of zero days is the default", `{"collection": {"days_until_recollect": 0}}`,
			collector.ScorecardOptions{Timeout: 15 * time.Minute, APIBaseURL: "https://api.github.com", CollectionCycle: 24 * time.Hour}},
		{"another GitHub host", `{"github": {"base_url": "https://ghe.example/api/v3"}, "collection": {"days_until_recollect": 2}}`,
			collector.ScorecardOptions{Timeout: 15 * time.Minute, APIBaseURL: "https://ghe.example/api/v3", CollectionCycle: 2 * 24 * time.Hour}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := loadConfigJSON(t, tc.cfg)
			want := tc.want
			want.RepoURL, want.RemotePrimary, want.GithubToken, want.InstrumentToken = "https://github.com/o/r", true, "tok-a,tok-b", "tok-a"
			got := runScorecardOptions(cfg, "https://github.com/o/r", "tok-a,tok-b", "tok-a")
			if !reflect.DeepEqual(got, want) {
				t.Errorf("options\n got %+v\nwant %+v", got, want)
			}
			if got.CollectionCycle != cfg.Collection.RecollectAfterDuration() {
				t.Errorf("the cycle is %s; the collection job's is %s", got.CollectionCycle, cfg.Collection.RecollectAfterDuration())
			}
		})
	}
}

// The pass hands RunScorecard the options of runScorecardOptions and nothing
// else, and never asks for a repository's wait: it runs every repository it
// lists.
func TestRunScorecardPassRunsEveryRepositoryWithTheBuiltOptions(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "cmd/aveloxis", "func runRunScorecard("))
	if !strings.Contains(body, "collector.RunScorecard(ctx, store, r.RepoID, runScorecardOptions(cfg, repoURL, token, instrumentToken), logger)") {
		t.Error("the pass must call collector.RunScorecard with runScorecardOptions(cfg, repoURL, token, instrumentToken): the options the tests read are then the options a run gets")
	}
	if strings.Contains(body, "collector.ScorecardOptions{") {
		t.Error("the pass builds a second set of options beside runScorecardOptions")
	}
	for _, banned := range []string{"CheckScorecardBackoff(", "ScorecardFailureState("} {
		if strings.Contains(body, banned) {
			t.Errorf("the pass calls %s: it must not look at a repository's wait", banned)
		}
	}
}

// fakeRunScorecardStore stands in for the store one run writes to. It keeps
// the failure count the way the two columns do: a counted run adds one and
// stamps the store's clock.
type fakeRunScorecardStore struct {
	mu       sync.Mutex
	failures int
	failedAt time.Time
	now      time.Time

	reads, records, clears, replaces int
}

func (f *fakeRunScorecardStore) ReplaceScorecard(context.Context, int64, string, []db.ScorecardRow, func(string, bool) bool) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.replaces++
	return true, nil
}

func (f *fakeRunScorecardStore) StoredScorecardMode(context.Context, int64) (string, bool, error) {
	return "", false, nil
}

func (f *fakeRunScorecardStore) ScorecardFailureState(context.Context, int64) (db.ScorecardFailureState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reads++
	return db.ScorecardFailureState{Failures: f.failures, LastFailedAt: f.failedAt, Now: f.now}, nil
}

func (f *fakeRunScorecardStore) RecordScorecardFailure(context.Context, int64) (db.ScorecardFailureState, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.records++
	f.failures++
	f.failedAt = f.now
	return db.ScorecardFailureState{Failures: f.failures, LastFailedAt: f.failedAt, Now: f.now}, nil
}

func (f *fakeRunScorecardStore) ClearScorecardFailures(context.Context, int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.clears++
	f.failures, f.failedAt = 0, time.Time{}
	return nil
}

// installSleepingScorecard puts a scorecard on PATH that sleeps past any
// time limit a test gives it.
func installSleepingScorecard(t *testing.T) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "scorecard"), []byte("#!/bin/sh\nexec sleep 30\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

// From the configuration to the log: a run of the pass that ends at its time
// limit is counted, and its WARN names when the collection job will next run
// scorecard for the repository, by the cycle the configuration sets
// (collection.days_until_recollect). The pass itself does not wait: a
// repository already inside a wait is run, and its count is never read.
//
// The time limit alone is the test's: the configuration's is in minutes.
func TestRunScorecardWarnNamesTheNextAttemptByTheConfiguredCycle(t *testing.T) {
	const day = 24 * time.Hour
	now := time.Date(2026, 12, 22, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name         string
		cfg          string
		failedBefore int           // counted runs before this one
		lastFailed   time.Duration // how long before now the last of them ended
		wantFailures float64
		wantNext     time.Time
	}{
		{"nothing configured, a first counted run: one cycle of a day", `{}`, 0, 0, 1, now.Add(day)},
		{"a cycle of three days, a repository inside its wait: four cycles after this run",
			`{"collection": {"days_until_recollect": 3}}`, 1, time.Hour, 2, now.Add(12 * day)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			installSleepingScorecard(t)
			cfg := loadConfigJSON(t, tc.cfg)
			store := &fakeRunScorecardStore{failures: tc.failedBefore, now: now}
			if tc.failedBefore > 0 {
				store.failedAt = now.Add(-tc.lastFailed)
			}
			var logs bytes.Buffer
			logger := slog.New(slog.NewJSONHandler(&logs, nil))

			opts := runScorecardOptions(cfg, "https://github.com/o/r", "tok-a", "")
			opts.Timeout = 300 * time.Millisecond
			res, err := collector.RunScorecard(context.Background(), store, 42, opts, logger)
			if res != nil || err == nil {
				t.Fatalf("result %v, error %v; want no result and an error from a run that ended at its limit", res, err)
			}
			if store.records != 1 || store.reads != 0 || store.clears != 0 || store.replaces != 0 {
				t.Fatalf("the store saw %d records, %d reads, %d clears, %d results; want the one counted run and nothing else", store.records, store.reads, store.clears, store.replaces)
			}

			var counted []map[string]any
			for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
				rec := map[string]any{}
				if err := json.Unmarshal([]byte(line), &rec); err != nil {
					t.Fatalf("log line %q: %v", line, err)
				}
				if msg, _ := rec["msg"].(string); strings.HasPrefix(msg, "scorecard ran into its time limit and stored nothing") {
					counted = append(counted, rec)
				}
			}
			if len(counted) != 1 {
				t.Fatalf("%d lines say the run was counted, want one:\n%s", len(counted), logs.String())
			}
			line := counted[0]
			if line["level"] != "WARN" || line["failed_attempts"] != tc.wantFailures || line["timed_out_modes"] != "remote" {
				t.Errorf("the WARN has level=%v failed_attempts=%v timed_out_modes=%v; want WARN, %v, remote", line["level"], line["failed_attempts"], line["timed_out_modes"], tc.wantFailures)
			}
			nextText, _ := line["next_attempt_at"].(string)
			next, perr := time.Parse(time.RFC3339Nano, nextText)
			if perr != nil {
				t.Fatalf("the WARN's next_attempt_at is %v, want a time: %v", line["next_attempt_at"], line)
			}
			if !next.Equal(tc.wantNext) {
				t.Errorf("the WARN names %s as the next attempt, want %s", next.UTC(), tc.wantNext)
			}
		})
	}
}
