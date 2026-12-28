// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/collector/distribution"
	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
	"github.com/aveloxis/aveloxis/internal/platform/depsdev"
	"github.com/aveloxis/aveloxis/internal/platform/ecosystems"
	"github.com/aveloxis/aveloxis/internal/platform/github"
)

// What the comparison's line says of the distribution worker, against what
// the worker's OWN writers leave in the database (0.30.5, review round 2).
//
// Until that round the line printed a value interpreted from two stored
// columns ("completed", "sidelined after failures", "no scan on record"),
// and its tests paired a forge with a value through a fake store. The
// worker's real writers leave other pairings: a repository of a forge the
// scanner does not list is stamped exactly as one it listed and found
// nothing in. So the line prints the stored facts and no verdict, and this
// test takes them from the worker itself: its dispatcher's claim, its real
// scanner (over a fake forge), its completion and its failure record,
// through the real store, to the line.

// claimsOnly is the store the worker under test is given: the real store,
// whose claim hands the worker only the repositories of this test. A
// repository of another test that the claim returns is neither scanned nor
// written to: its claim is kept open (so the next claim passes over it) and
// released, untouched, when the worker has stopped.
type claimsOnly struct {
	*db.PostgresStore
	mu   sync.Mutex
	mine map[int64]bool
	held []*db.DistributionJob
}

// claimsOnlyMostHeld is the most claims of other tests' repositories the
// wrapper keeps open at once: each holds a connection of the pool.
const claimsOnlyMostHeld = 6

func (c *claimsOnly) ClaimNextDistributionRepo(ctx context.Context, cadence time.Duration, immediatePartialReclaim bool) (*db.DistributionJob, error) {
	for {
		job, err := c.PostgresStore.ClaimNextDistributionRepo(ctx, cadence, immediatePartialReclaim)
		if err != nil || job == nil {
			return job, err
		}
		c.mu.Lock()
		mine := c.mine[job.RepoID]
		if !mine {
			c.held = append(c.held, job)
		}
		held := len(c.held)
		c.mu.Unlock()
		if mine {
			return job, nil
		}
		if held > claimsOnlyMostHeld {
			return nil, fmt.Errorf("more than %d repositories of other tests are waiting for the distribution worker in this database", claimsOnlyMostHeld)
		}
	}
}

func (c *claimsOnly) only(ids ...int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.mine = map[int64]bool{}
	for _, id := range ids {
		c.mine[id] = true
	}
}

func (c *claimsOnly) releaseHeld(t *testing.T) {
	t.Helper()
	c.mu.Lock()
	held := c.held
	c.held = nil
	c.mu.Unlock()
	for _, job := range held {
		if err := c.ReleaseDistributionClaim(context.Background(), job); err != nil {
			t.Errorf("releasing the claim of repository %d, which is another test's: %v", job.RepoID, err)
		}
	}
}

func TestTheLinePrintsWhatTheWorkerStoredOfEachRepository(t *testing.T) {
	f := newWholeReplaceFixture(t, "ownfacts", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, npmAnswer) })
	ctx := context.Background()
	store := f.store
	quiet := slog.New(slog.NewTextHandler(io.Discard, nil))

	// The repository, as the forge serves it and as its clone holds it.
	files := map[string]string{
		"package.json":     `{"name":"@own/facts"}`,
		"web/package.json": `{"name":"own-facts-web"}`,
	}
	dir := writeClone(t, files)
	wire, err := readOwnNames(dir)
	if err != nil {
		t.Fatal(err)
	}
	read, err := checkOwnNames(wire)
	if err != nil {
		t.Fatal(err)
	}

	// Four repositories the worker may claim: one on gitlab.com, one at a
	// generic git URL, two on github.com (the second is the one whose scans
	// fail from the first).
	owner := "_avownfacts"
	stamp := time.Now().UnixNano()
	repo := func(platformID model.Platform, url, name string) int64 {
		t.Helper()
		id, err := store.UpsertRepo(ctx, &model.Repo{Platform: platformID, GitURL: url, Owner: owner, Name: name})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			for _, stmt := range []string{
				"DELETE FROM aveloxis_data.repo_distribution_manifest_history WHERE repo_id = $1",
				"DELETE FROM aveloxis_data.repo_distribution_manifest WHERE repo_id = $1",
				"DELETE FROM aveloxis_data.repo_distribution_history WHERE repo_id = $1",
				"DELETE FROM aveloxis_data.repo_distribution WHERE repo_id = $1",
				"DELETE FROM aveloxis_ops.collection_queue WHERE repo_id = $1",
				"DELETE FROM aveloxis_data.repos WHERE repo_id = $1",
			} {
				_, _ = store.Pool().Exec(context.Background(), stmt, id)
			}
		})
		if _, err := store.Pool().Exec(ctx, `INSERT INTO aveloxis_ops.collection_queue (repo_id, status, due_at, last_collected)
			VALUES ($1, 'queued', NOW() + interval '7 days', NOW() - interval '1 day')`, id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	lab := fmt.Sprintf("lab%d", stamp)
	plain := fmt.Sprintf("plain%d", stamp)
	hub := fmt.Sprintf("hub%d", stamp)
	failing := fmt.Sprintf("failing%d", stamp)
	labID := repo(model.PlatformGitLab, "https://gitlab.com/"+owner+"/"+lab, lab)
	plainID := repo(model.PlatformGenericGit, "https://git.example.org/"+owner+"/"+plain+".git", plain)
	hubID := repo(model.PlatformGitHub, "https://github.com/"+owner+"/"+hub, hub)
	failingID := repo(model.PlatformGitHub, "https://github.com/"+owner+"/"+failing, failing)

	// The fake forge and the two registries, which know nothing. The forge
	// serves the files above for every repository; a repository named in
	// refused has its release listing refused, which the scanner takes as no
	// answer: its scan fails.
	var forgeMu sync.Mutex
	refused := map[string]bool{failing: true}
	asked := map[string]int{}
	empty := func(body string) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, body)
		}))
		t.Cleanup(s.Close)
		return s
	}
	deps, eco := empty(`{"versions":[]}`), empty(`[]`)
	type entry struct {
		Type string `json:"type"`
		Name string `json:"name"`
		Path string `json:"path"`
	}
	forge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		rest, ok := strings.CutPrefix(r.URL.Path, "/repos/"+owner+"/")
		name, what, _ := strings.Cut(rest, "/")
		forgeMu.Lock()
		asked[name]++
		refuse := refused[name]
		forgeMu.Unlock()
		path, contents := strings.CutPrefix(what, "contents")
		path = strings.TrimPrefix(path, "/")
		switch {
		case !ok || !contents:
			if ok && what == "releases" && refuse {
				w.WriteHeader(http.StatusUnprocessableEntity)
				_, _ = io.WriteString(w, `{"message":"Validation Failed"}`)
				return
			}
			_, _ = io.WriteString(w, `[]`) // releases, packages: nothing
		case path == "":
			_ = json.NewEncoder(w).Encode([]entry{{"file", "package.json", "package.json"}, {"dir", "web", "web"}})
		case path == "web":
			_ = json.NewEncoder(w).Encode([]entry{{"file", "package.json", "web/package.json"}})
		case files[path] != "":
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "file", "path": path, "size": len(files[path]), "encoding": "base64",
				"content": base64.StdEncoding.EncodeToString([]byte(files[path]))})
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"Not Found","status":"404"}`)
		}
	}))
	t.Cleanup(forge.Close)
	scanner := distribution.NewCompositeScanner(depsdev.New(depsdev.Options{BaseURL: deps.URL}), ecosystems.New(ecosystems.Options{BaseURL: eco.URL}),
		github.New(forge.URL, platform.NewKeyPool([]string{"test-token"}, quiet), quiet), quiet)

	// stored is what the database holds of the worker for a repository,
	// read with no function of the change under test.
	type facts struct {
		LastRun     bool
		Failed      int
		Rows, Named int
	}
	stored := func(id int64) facts {
		t.Helper()
		var got facts
		var failed *int
		if err := store.Pool().QueryRow(ctx, `
			SELECT r.distribution_last_run IS NOT NULL, r.distribution_failed_attempts,
			       (SELECT count(*) FROM aveloxis_data.repo_distribution_manifest m WHERE m.repo_id = r.repo_id),
			       (SELECT count(*) FROM aveloxis_data.repo_distribution_manifest m WHERE m.repo_id = r.repo_id AND COALESCE(m.package_name_declared, '') <> '')
			FROM aveloxis_data.repos r WHERE r.repo_id = $1`, id).Scan(&got.LastRun, &failed, &got.Rows, &got.Named); err != nil {
			t.Fatal(err)
		}
		if failed != nil {
			got.Failed = *failed
		}
		return got
	}
	// line is the comparison's line for a repository, read from the real
	// store; printed are the facts on it.
	line := func(id int64) map[string]any {
		t.Helper()
		var log bytes.Buffer
		ac := &AnalysisCollector{store: store, logger: slog.New(slog.NewJSONHandler(&log, nil)), OwnPackageNamesCompare: true}
		ac.compareOwnPackageNames(ctx, id, &cloneRead{run: &manifestRun{ownNames: read}})
		lines := jsonLines(t, &log)
		if len(lines) != 1 || lines[0]["msg"] != ownNamesLineMessage {
			t.Fatalf("repository %d: the comparison logged %v; want its one line", id, lines)
		}
		return lines[0]
	}
	// printedIsStored holds the line to the database, and the database to
	// what the worker's writers are known to leave in this state.
	printedIsStored := func(what string, id int64, platformName string, want facts, counts map[string]float64) {
		t.Helper()
		have := stored(id)
		if have != want {
			t.Errorf("%s: the worker left %+v in the database; this test expected %+v", what, have, want)
		}
		got := line(id)
		if got["platform"] != platformName || got["worker_last_run_recorded"] != have.LastRun || got["worker_failed_attempts"] != float64(have.Failed) ||
			got["worker_rows"] != float64(have.Rows) || got["worker_named"] != float64(have.Named) {
			t.Errorf("%s: the line says platform %v, worker_last_run_recorded %v, worker_failed_attempts %v, worker_rows %v, worker_named %v; stored are %+v on %s",
				what, got["platform"], got["worker_last_run_recorded"], got["worker_failed_attempts"], got["worker_rows"], got["worker_named"], have, platformName)
		}
		for k, v := range counts {
			if got[k] != v {
				t.Errorf("%s: the line's %s = %v, want %v", what, k, got[k], v)
			}
		}
		for k := range got {
			if strings.HasPrefix(k, "worker_scan") {
				t.Errorf("%s: the line has %s: a verdict on the worker's scanning, which it does not give", what, k)
			}
		}
	}

	// work runs the real worker over the repositories named until the
	// condition holds, then stops it.
	claims := &claimsOnly{PostgresStore: store}
	work := func(what string, until func() bool, ids ...int64) {
		t.Helper()
		claims.only(ids...)
		w := distribution.NewWorker(distribution.WorkerOptions{Store: claims, Scanner: scanner, Workers: 1, Logger: quiet, Cadence: time.Millisecond})
		runCtx, cancel := context.WithCancel(ctx)
		returned := make(chan struct{})
		go func() {
			defer close(returned)
			w.Run(runCtx)
		}()
		reached := false
		for began := time.Now(); time.Since(began) < 30*time.Second; time.Sleep(10 * time.Millisecond) {
			if until() {
				reached = true
				break
			}
		}
		cancel()
		select {
		case <-returned:
		case <-time.After(30 * time.Second):
			t.Fatalf("%s: the worker's Run did not return 30s after the stop", what)
		}
		claims.releaseHeld(t)
		if !reached {
			t.Fatalf("%s: not reached in 30s; stored are lab %+v, plain %+v, hub %+v, failing %+v", what, stored(labID), stored(plainID), stored(hubID), stored(failingID))
		}
	}
	// liftBackoff lets the next claim take a repository whose last scan
	// failed: the wait after a failure is minutes, and nothing else of the
	// row is touched.
	liftBackoff := func(ids ...int64) {
		t.Helper()
		for _, id := range ids {
			if _, err := store.Pool().Exec(ctx, `UPDATE aveloxis_data.repos SET distribution_last_failed_at = NULL WHERE repo_id = $1`, id); err != nil {
				t.Fatal(err)
			}
		}
	}

	// Before the worker has come to any of them.
	never := facts{}
	printedIsStored("gitlab.com, before the worker", labID, "GitLab", never, map[string]float64{"analysis_only_no_worker_rows": 2})
	printedIsStored("github.com, before the worker", hubID, "GitHub", never, map[string]float64{"analysis_only_no_worker_rows": 2})

	// The worker's first pass over all four.
	work("the first scan of each", func() bool {
		return stored(labID).LastRun && stored(plainID).LastRun && stored(hubID).LastRun && stored(failingID).Failed == 1
	}, labID, plainID, hubID, failingID)
	// A repository of a forge the scanner does not list is stamped by the
	// completion as the one it listed is: a last-run time, no failure, and
	// no row. The line says exactly that and draws no conclusion; the
	// forge was never asked about either.
	passedOver := facts{LastRun: true}
	printedIsStored("gitlab.com, after the worker's scan", labID, "GitLab", passedOver, map[string]float64{"analysis_only_no_worker_rows": 2, "agree": 0})
	printedIsStored("a generic git URL, after the worker's scan", plainID, "Git", passedOver, map[string]float64{"analysis_only_no_worker_rows": 2, "agree": 0})
	forgeMu.Lock()
	if asked[lab] != 0 || asked[plain] != 0 || asked[hub] == 0 || asked[failing] == 0 {
		t.Errorf("the forge was asked %d times about the gitlab.com repository, %d about the generic one, %d and %d about the two on github.com; want 0, 0 and some", asked[lab], asked[plain], asked[hub], asked[failing])
	}
	forgeMu.Unlock()
	// The one it listed: its two manifests, named, and the comparison is
	// made against the rows the worker's own writer stored.
	listed := facts{LastRun: true, Rows: 2, Named: 2}
	printedIsStored("github.com, after a scan that listed it", hubID, "GitHub", listed, map[string]float64{"agree": 2, "differ": 0, "analysis_only_no_worker_rows": 0})
	// A first scan that failed: no last-run time, one failure, no row.
	printedIsStored("github.com, after one failed scan and none completed", failingID, "GitHub", facts{Failed: 1}, map[string]float64{"analysis_only_no_worker_rows": 2})

	// Failures after a success, and failures only, to the sideline and one
	// past it. The repository that was listed keeps its last-run time and
	// its rows through every failure; the other, which has one failure
	// already, gets a last-run time from the failure that sidelines it.
	forgeMu.Lock()
	refused[hub] = true
	forgeMu.Unlock()
	for attempt := 1; attempt <= db.DistributionMaxFailures; attempt++ {
		liftBackoff(hubID, failingID)
		work(fmt.Sprintf("failed scan %d", attempt), func() bool {
			return stored(hubID).Failed >= attempt && stored(failingID).Failed >= attempt+1
		}, hubID, failingID)
		what := fmt.Sprintf("after %d failed scans in a row", attempt)
		printedIsStored("github.com, listed once, "+what, hubID, "GitHub", facts{LastRun: true, Failed: attempt, Rows: 2, Named: 2}, map[string]float64{"agree": 2})
		printedIsStored(fmt.Sprintf("github.com, never listed, after %d failed scans and none completed", attempt+1), failingID, "GitHub",
			facts{LastRun: attempt+1 >= db.DistributionMaxFailures, Failed: attempt + 1}, map[string]float64{"analysis_only_no_worker_rows": 2})
	}

	// The operator's documented statement (at db.DistributionMaxFailures)
	// clears both values and leaves the rows: no last-run time is recorded,
	// and the rows of the earlier scan are compared all the same.
	if _, err := store.Pool().Exec(ctx, `UPDATE aveloxis_data.repos
		SET distribution_failed_attempts = 0, distribution_last_failed_at = NULL, distribution_last_run = NULL
		WHERE repo_id = $1`, hubID); err != nil {
		t.Fatal(err)
	}
	printedIsStored("github.com, after the documented reset", hubID, "GitHub", facts{Rows: 2, Named: 2}, map[string]float64{"agree": 2, "analysis_only_no_worker_rows": 0})

	// And the scan that follows it, listed again.
	forgeMu.Lock()
	refused[hub] = false
	forgeMu.Unlock()
	work("the scan after the reset", func() bool { return stored(hubID).LastRun }, hubID)
	printedIsStored("github.com, after the scan that followed the reset", hubID, "GitHub", listed, map[string]float64{"agree": 2})

	// A read of the worker's side that fails is still no line.
	var log bytes.Buffer
	gone := &AnalysisCollector{store: store, logger: slog.New(slog.NewJSONHandler(&log, nil)), OwnPackageNamesCompare: true}
	gone.compareOwnPackageNames(ctx, -int64(stamp%1_000_000)-7, &cloneRead{run: &manifestRun{ownNames: read}})
	if lines := jsonLines(t, &log); len(lines) != 1 || lines[0]["msg"] != ownNamesWorkerReadMessage {
		t.Errorf("a repository that is not in the database: logged %v; want the one WARN and no line", lines)
	}
}
