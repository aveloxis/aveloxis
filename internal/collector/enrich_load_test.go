// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"archive/zip"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/db"
	"github.com/aveloxis/aveloxis/internal/enrich"
	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// fakeEnrichStore records what a loader asked of the store, in order.
type fakeEnrichStore struct {
	mu        sync.Mutex
	calls     []string
	busy      bool
	state     map[string]db.AdvisorySourceState
	held      []string
	snapshot  map[string][]string
	added     map[string][]string
	scores    []model.ExploitScore
	scoreDate time.Time
	records   []model.CVERecordState
	guard     db.ClearGuard
	result    db.AdvisoryFactLoad
	applyErr  error
	// onSnapshot sees the guard of every snapshot call.
	onSnapshot func(db.ClearGuard)
	// lostAt: the source lock's confirmation fails from this one on (1 =
	// the first); 0 never.
	lostAt int
	// handed is the source lock the store last handed out. Every write
	// must be given it, as the real store's fence needs (db.SourceLock in
	// sourceLoadTx): a write given anything else fails, so every loader
	// test also pins that each write carries the load's lock.
	handed *fakeSourceLock
}

// errWriteWithoutTheLoadsLock: a write was not given the source lock the
// load holds.
var errWriteWithoutTheLoadsLock = errors.New("a write was not given the source lock the load holds")

// fenced is the fake's stand-in for the real store's fence: nil only when
// held is the lock this store handed out.
func (f *fakeEnrichStore) fenced(held db.SourceLock) error {
	if f.handed == nil || held != db.SourceLock(f.handed) {
		f.note("unfenced")
		return errWriteWithoutTheLoadsLock
	}
	return nil
}

func newFakeEnrichStore() *fakeEnrichStore {
	return &fakeEnrichStore{state: map[string]db.AdvisorySourceState{}, snapshot: map[string][]string{}, added: map[string][]string{}}
}

func (f *fakeEnrichStore) note(s string) {
	f.mu.Lock()
	f.calls = append(f.calls, s)
	f.mu.Unlock()
}

func (f *fakeEnrichStore) HoldAdvisorySourceLock(_ context.Context, source string) (db.SourceLock, bool, error) {
	if f.busy {
		return nil, false, nil
	}
	f.note("lock")
	f.handed = &fakeSourceLock{f: f}
	return f.handed, true, nil
}

// fakeSourceLock is the fake store's source lock. lostAt makes the
// confirmation that many confirmations in (1 = the first) fail, and every
// one after it: the lock was lost there.
type fakeSourceLock struct {
	f        *fakeEnrichStore
	confirms int
	released bool
}

func (l *fakeSourceLock) Confirm(context.Context) error {
	l.confirms++
	l.f.note("confirm")
	if l.released {
		return errors.New("confirmed after its release")
	}
	if l.f.lostAt > 0 && l.confirms >= l.f.lostAt {
		return errors.New("the source lock's session is gone")
	}
	return nil
}

func (l *fakeSourceLock) Release() {
	if l.released {
		return
	}
	l.released = true
	l.f.note("unlock")
}

func (f *fakeEnrichStore) GetAdvisorySourceState(_ context.Context, source string) (db.AdvisorySourceState, error) {
	return f.state[source], nil
}

func (f *fakeEnrichStore) RecordAdvisorySourceLoad(_ context.Context, held db.SourceLock, source, stamp string, rows int) error {
	if err := f.fenced(held); err != nil {
		return err
	}
	f.note("record")
	st := f.state[source]
	now := time.Now()
	st.Stamp, st.FileRows, st.LoadedAt = stamp, rows, &now
	f.state[source] = st
	return nil
}

func (f *fakeEnrichStore) StartAdvisorySourceHold(_ context.Context, held db.SourceLock, _ string) error {
	if err := f.fenced(held); err != nil {
		return err
	}
	f.note("hold")
	return nil
}

func (f *fakeEnrichStore) EndAdvisorySourceHold(_ context.Context, held db.SourceLock, _ string) error {
	if err := f.fenced(held); err != nil {
		return err
	}
	f.note("release-hold")
	return nil
}

func (f *fakeEnrichStore) ApplyExploitedSnapshot(_ context.Context, held db.SourceLock, source string, ids []string, guard db.ClearGuard) (db.AdvisoryFactLoad, error) {
	if err := f.fenced(held); err != nil {
		return db.AdvisoryFactLoad{}, err
	}
	f.note("snapshot")
	if f.applyErr != nil {
		return db.AdvisoryFactLoad{}, f.applyErr
	}
	f.snapshot[source], f.guard = ids, guard
	if f.onSnapshot != nil {
		f.onSnapshot(guard)
	}
	return f.result, nil
}

func (f *fakeEnrichStore) AddExploitedAssertions(_ context.Context, held db.SourceLock, source string, ids []string) (db.AdvisoryFactLoad, error) {
	if err := f.fenced(held); err != nil {
		return db.AdvisoryFactLoad{}, err
	}
	f.note("add")
	f.added[source] = ids
	return f.result, nil
}

func (f *fakeEnrichStore) ApplyExploitScores(_ context.Context, held db.SourceLock, scores []model.ExploitScore, date time.Time, guard db.ClearGuard) (db.AdvisoryFactLoad, error) {
	if err := f.fenced(held); err != nil {
		return db.AdvisoryFactLoad{}, err
	}
	f.note("scores")
	f.scores, f.scoreDate, f.guard = scores, date, guard
	return f.result, nil
}

func (f *fakeEnrichStore) ApplyCVERecords(_ context.Context, held db.SourceLock, recs []model.CVERecordState) (db.AdvisoryFactLoad, error) {
	if err := f.fenced(held); err != nil {
		return db.AdvisoryFactLoad{}, err
	}
	f.note("records")
	f.records = recs
	return f.result, nil
}

func (f *fakeEnrichStore) HeldSourceIDs(context.Context) ([]string, error) { return f.held, nil }

func (f *fakeEnrichStore) did() string { return strings.Join(f.calls, ",") }

func pointAt(t *testing.T, target *string, url string) {
	t.Helper()
	old := *target
	*target = url
	t.Cleanup(func() { *target = old })
}

const kevBody = `{"catalogVersion":"2026.11.27","count":2,"vulnerabilities":[{"cveID":"CVE-2026-0002"},{"cveID":"CVE-2026-0001"}]}`

func TestLoadKEV(t *testing.T) {
	body, status := kevBody, http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &kevCatalogueURL, srv.URL+"/kev.json")
	ctx := context.Background()
	opts := EnrichOptions{Guard: db.ClearGuard{Share: 0.05, Min: 20}}

	store := newFakeEnrichStore()
	out, err := LoadKEV(ctx, store, quiet(), opts)
	if err != nil {
		t.Fatal(err)
	}
	if got := store.snapshot[db.SourceKEV]; !reflect.DeepEqual(got, []string{"CVE-2026-0001", "CVE-2026-0002"}) {
		t.Errorf("the snapshot applied: %v", got)
	}
	if store.guard != opts.Guard {
		t.Errorf("the guard handed to the store is %+v, want the caller's %+v", store.guard, opts.Guard)
	}
	// The hold starts before anything is applied and ends after the load
	// is recorded; the lock spans all of it, and is confirmed held before
	// the apply and before the record (R2L-5).
	if want := "lock,hold,confirm,snapshot,confirm,record,release-hold,unlock"; store.did() != want {
		t.Errorf("order of store calls: %s, want %s", store.did(), want)
	}
	if st := store.state[db.SourceKEV]; st.Stamp != "2026.11.27" || st.FileRows != 2 || out.Stamp != "2026.11.27" {
		t.Errorf("recorded %+v, outcome %+v", st, out)
	}

	// The same catalogue again: nothing to apply.
	store.calls = nil
	if out, err = LoadKEV(ctx, store, quiet(), opts); err != nil || out.Skipped == "" {
		t.Errorf("the same version again: %+v, %v; want skipped", out, err)
	}
	if strings.Contains(store.did(), "snapshot") {
		t.Errorf("the same version was applied again: %s", store.did())
	}
	// ... unless removals are held: then every load measures and says so
	// again.
	st := store.state[db.SourceKEV]
	st.HeldClears = 30
	store.state[db.SourceKEV] = st
	store.calls = nil
	if _, err = LoadKEV(ctx, store, quiet(), opts); err != nil || !strings.Contains(store.did(), "snapshot") {
		t.Errorf("with removals held the same version was not measured again: %s, %v", store.did(), err)
	}

	// A copy that is not whole, and a failing host, apply nothing and end
	// no hold (SR-5).
	for name, set := range map[string]func(){
		"a count that disagrees": func() { body, status = strings.Replace(kevBody, `"count":2`, `"count":9`, 1), http.StatusOK },
		"a server error":         func() { body, status = "oops", http.StatusInternalServerError },
		"an HTML page":           func() { body, status = "<html>maintenance</html>", http.StatusOK },
	} {
		set()
		store := newFakeEnrichStore()
		if _, err := LoadKEV(ctx, store, quiet(), opts); err == nil {
			t.Errorf("%s: no error", name)
		}
		if strings.Contains(store.did(), "snapshot") || strings.Contains(store.did(), "record") || strings.Contains(store.did(), "release-hold") {
			t.Errorf("%s: the store was written: %s", name, store.did())
		}
	}

	// Another process holds the source: skipped, nothing fetched.
	body, status = kevBody, http.StatusOK
	busy := newFakeEnrichStore()
	busy.busy = true
	if out, err := LoadKEV(ctx, busy, quiet(), opts); err != nil || out.Skipped == "" || busy.did() != "" {
		t.Errorf("a busy source: %+v, %v, calls %q; want skipped with nothing done", out, err, busy.did())
	}
}

func gzipped(body string) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write([]byte(body))
	_ = w.Close()
	return buf.Bytes()
}

func epssFile(date string, rows ...string) string {
	return "#model_version:v2026.06.15,score_date:" + date + "\ncve,epss,percentile\n" + strings.Join(rows, "\n") + "\n"
}

func TestLoadEPSS(t *testing.T) {
	file := gzipped(epssFile("2026-11-28T12:00:21Z", "CVE-2026-0001,0.5,0.9", "CVE-2026-0002,0.1,0.5", "CVE-2026-0003,0.2,0.6", "CVE-2026-0004,0.3,0.7"))
	mux := http.NewServeMux()
	// The current file is a redirect with a relative target, as the
	// source serves it.
	mux.HandleFunc("/epss_scores-current.csv.gz", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "epss_scores-2026-11-28.csv.gz")
		w.WriteHeader(http.StatusFound)
	})
	mux.HandleFunc("/epss_scores-2026-11-28.csv.gz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(file) })
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	pointAt(t, &epssCurrentURL, srv.URL+"/epss_scores-current.csv.gz")
	ctx := context.Background()
	opts := EnrichOptions{Guard: db.ClearGuard{Share: 0.5, Min: 1}}

	store := newFakeEnrichStore()
	store.held = []string{"CVE-2026-0001", "CVE-2026-0003", "GHSA-not-a-cve"}
	out, err := LoadEPSS(ctx, store, quiet(), opts)
	if err != nil {
		t.Fatal(err)
	}
	want := []model.ExploitScore{{SourceID: "CVE-2026-0001", Score: 0.5, Percentile: 0.9}, {SourceID: "CVE-2026-0003", Score: 0.2, Percentile: 0.6}}
	if !reflect.DeepEqual(store.scores, want) {
		t.Errorf("scores handed to the store: %+v, want only those of carried identifiers %+v", store.scores, want)
	}
	// The caller's guard reaches the store (review round 6: asserted for
	// KEV only; an EPSS load handed an empty guard passed).
	if store.guard != opts.Guard {
		t.Errorf("the guard handed to the store is %+v, want the caller's %+v", store.guard, opts.Guard)
	}
	if !store.scoreDate.Equal(time.Date(2026, 11, 28, 12, 0, 21, 0, time.UTC)) {
		t.Errorf("score date %v", store.scoreDate)
	}
	if st := store.state[db.SourceEPSS]; st.Stamp != "2026-11-28T12:00:21Z" || st.FileRows != 4 || out.Stamp != st.Stamp {
		t.Errorf("recorded %+v", st)
	}

	// The same day's file again is not applied; an OLDER one is refused.
	store.calls = nil
	if out, err := LoadEPSS(ctx, store, quiet(), opts); err != nil || out.Skipped == "" || strings.Contains(store.did(), "scores") {
		t.Errorf("the same file again: %+v, %v, %s", out, err, store.did())
	}
	st := store.state[db.SourceEPSS]
	st.Stamp = "2026-11-29T12:00:00Z"
	store.state[db.SourceEPSS] = st
	store.calls = nil
	if _, err := LoadEPSS(ctx, store, quiet(), opts); err == nil || strings.Contains(store.did(), "scores") {
		t.Errorf("a file older than the one applied: err %v, calls %s; want refused", err, store.did())
	}
	// The row floor: the previous load had 9 rows; with a share of one
	// half the floor is 4.5, and this file has 4.
	st.Stamp, st.FileRows = "2026-11-27T12:00:00Z", 9
	store.state[db.SourceEPSS] = st
	store.calls = nil
	if _, err := LoadEPSS(ctx, store, quiet(), opts); err == nil || strings.Contains(store.did(), "scores") {
		t.Errorf("a file with fewer rows than the floor: err %v, calls %s; want refused", err, store.did())
	}
	st.FileRows = 8 // the floor is exactly 4: a file AT the floor is taken
	store.state[db.SourceEPSS] = st
	store.calls = nil
	if _, err := LoadEPSS(ctx, store, quiet(), opts); err != nil || !strings.Contains(store.did(), "scores") {
		t.Errorf("a file at the floor: err %v, calls %s; want applied", err, store.did())
	}
	// A truncated stream applies nothing.
	file = file[:len(file)-5]
	fresh := newFakeEnrichStore()
	if _, err := LoadEPSS(ctx, fresh, quiet(), opts); err == nil || strings.Contains(fresh.did(), "scores") {
		t.Errorf("a truncated file: err %v, calls %s", err, fresh.did())
	}
}

func TestLoadEUVD(t *testing.T) {
	pages := map[string]string{
		"0": `{"items":[{"id":"EUVD-1","aliases":"CVE-2026-0001\n"},{"id":"EUVD-2","aliases":"GHSA-x\nCVE-2026-0002\n"}],"total":5}`,
		"1": `{"items":[{"id":"EUVD-3","aliases":""},{"id":"EUVD-4","aliases":"CVE-2026-0004"}],"total":5}`,
		"2": `{"items":[{"id":"EUVD-5","aliases":"CVE-2026-0005"}],"total":5}`,
	}
	failPage := ""
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// These cases are the walk's alone: the list's file is absent.
		if r.URL.Path != "/api/search" {
			http.NotFound(w, r)
			return
		}
		q := r.URL.Query()
		asked = append(asked, q.Get("page")+"/"+q.Get("size")+"/"+q.Get("exploited"))
		if q.Get("page") == failPage {
			http.Error(w, "no", http.StatusBadGateway)
			return
		}
		body, ok := pages[q.Get("page")]
		if !ok {
			body = `{"items":[],"total":5}`
		}
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &euvdSearchURL, srv.URL+"/api/search")
	pointAt(t, &euvdDumpURL, srv.URL+"/api/kev/dump")
	oldSize := euvdPageSize
	euvdPageSize = 2
	t.Cleanup(func() { euvdPageSize = oldSize })
	ctx := context.Background()

	store := newFakeEnrichStore()
	euvdOpts := EnrichOptions{Guard: db.ClearGuard{Share: 0.25, Min: 3}}
	if _, err := LoadEUVD(ctx, store, quiet(), euvdOpts); err != nil {
		t.Fatal(err)
	}
	// The caller's guard reaches the store, unconfirmed (review round 6:
	// a load that handed over a confirmed guard, which holds no removal
	// ever, passed this test).
	if store.guard != euvdOpts.Guard {
		t.Errorf("the guard handed to the store is %+v, want the caller's %+v", store.guard, euvdOpts.Guard)
	}
	got := append([]string{}, store.snapshot[db.SourceEUVD]...)
	sort.Strings(got)
	want := []string{"CVE-2026-0001", "CVE-2026-0002", "CVE-2026-0004", "CVE-2026-0005", "EUVD-1", "EUVD-2", "EUVD-3", "EUVD-4", "EUVD-5", "GHSA-x"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("a completed walk applied %v, want %v", got, want)
	}
	if want := []string{"0/2/true", "1/2/true", "2/2/true"}; !reflect.DeepEqual(asked, want) {
		t.Errorf("pages asked: %v, want %v", asked, want)
	}

	// A walk that does not complete is not a snapshot: absence from the
	// pages read is not removal. What was read is added; nothing clears.
	failPage = "1"
	store = newFakeEnrichStore()
	if _, err := LoadEUVD(ctx, store, quiet(), EnrichOptions{}); err == nil {
		t.Error("an incomplete walk reported no error")
	}
	if _, snap := store.snapshot[db.SourceEUVD]; snap {
		t.Error("an incomplete walk was applied as a snapshot")
	}
	if got := store.added[db.SourceEUVD]; !reflect.DeepEqual(got, []string{"EUVD-1", "CVE-2026-0001", "EUVD-2", "GHSA-x", "CVE-2026-0002"}) {
		t.Errorf("an incomplete walk added %v, want the first page's identifiers", got)
	}
	if strings.Contains(store.did(), "record") || strings.Contains(store.did(), "release-hold") {
		t.Errorf("an incomplete walk was recorded as a load: %s", store.did())
	}
	// The list shrinking under the walk (fewer entries read than the
	// total stated) is incomplete too.
	failPage = ""
	pages["2"] = `{"items":[],"total":5}`
	store = newFakeEnrichStore()
	if _, err := LoadEUVD(ctx, store, quiet(), EnrichOptions{}); err == nil {
		t.Error("a walk that read fewer entries than the stated total reported no error")
	} else if _, snap := store.snapshot[db.SourceEUVD]; snap {
		t.Error("a short walk was applied as a snapshot")
	}
}

func zipBytes(files map[string]string) []byte {
	var buf bytes.Buffer
	w := zip.NewWriter(&buf)
	names := make([]string, 0, len(files))
	for n := range files {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		f, _ := w.Create(n)
		_, _ = f.Write([]byte(files[n]))
	}
	_ = w.Close()
	return buf.Bytes()
}

func TestLoadCVERecords(t *testing.T) {
	rec := func(id, state string) string {
		return fmt.Sprintf(`{"cveMetadata":{"cveId":%q,"state":%q}}`, id, state)
	}
	inner := zipBytes(map[string]string{
		"cves/2026/0xxx/CVE-2026-0001.json": rec("CVE-2026-0001", "REJECTED"),
		"cves/2026/0xxx/CVE-2026-0002.json": rec("CVE-2026-0002", "PUBLISHED"),
		"cves/2026/0xxx/CVE-2026-0003.json": rec("CVE-2026-0003", "PUBLISHED"),
	})
	archive := zipBytes(map[string]string{"cves.zip": string(inner)})
	var srvURL string
	mux := http.NewServeMux()
	apiVersion := ""
	mux.HandleFunc("/repos/CVEProject/cvelistV5/releases/latest", func(w http.ResponseWriter, r *http.Request) {
		apiVersion = r.Header.Get("X-GitHub-Api-Version")
		fmt.Fprintf(w, `{"tag_name":"cve_2026-11-29_0300Z","assets":[
		  {"name":"2026-11-29_delta_CVEs_at_0300Z.zip","size":10,"browser_download_url":"%s/dl/delta.zip"},
		  {"name":"2026-11-29_all_CVEs_at_midnight.zip.zip","size":%d,"browser_download_url":"%s/dl/all.zip.zip"},
		  {"name":"release_notes.md","size":3,"browser_download_url":"%s/dl/notes.md"}]}`, srvURL, len(archive), srvURL, srvURL)
	})
	mux.HandleFunc("/dl/all.zip.zip", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write(archive) })
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	srvURL = srv.URL
	pointAt(t, &cveReleaseLatestURL, srv.URL+"/repos/CVEProject/cvelistV5/releases/latest")
	ctx := context.Background()
	work := t.TempDir()

	store := newFakeEnrichStore()
	store.held = []string{"CVE-2026-0001", "CVE-2026-0002", "GHSA-not-a-cve", "CVE-2026-7777"}
	out, err := LoadCVERecords(ctx, store, quiet(), EnrichOptions{WorkDir: work})
	if err != nil {
		t.Fatal(err)
	}
	want := []model.CVERecordState{{CVEID: "CVE-2026-0001", State: "REJECTED"}, {CVEID: "CVE-2026-0002", State: "PUBLISHED"}}
	if !reflect.DeepEqual(store.records, want) {
		t.Errorf("records handed to the store: %+v, want %+v", store.records, want)
	}
	if st := store.state[db.SourceCVE]; st.Stamp != "2026-11-29_all_CVEs_at_midnight.zip.zip" || st.FileRows != 3 || out.Stamp != st.Stamp {
		t.Errorf("recorded %+v", st)
	}
	if left, _ := os.ReadDir(work); len(left) != 0 {
		t.Errorf("the working directory holds %d entries after the load, want none: the download is removed", len(left))
	}
	if apiVersion != platform.GitHubAPIVersion {
		t.Errorf("the release request sent API version %q, want the pinned %q", apiVersion, platform.GitHubAPIVersion)
	}
	// The same file again is not downloaded a second time.
	store.calls = nil
	if out, err := LoadCVERecords(ctx, store, quiet(), EnrichOptions{WorkDir: work}); err != nil || out.Skipped == "" || strings.Contains(store.did(), "records") {
		t.Errorf("the same release file again: %+v, %v, %s", out, err, store.did())
	}
	// A file over the bound is refused before anything is applied.
	oldMax := cveArchiveMaxBytes
	cveArchiveMaxBytes = 16
	t.Cleanup(func() { cveArchiveMaxBytes = oldMax })
	fresh := newFakeEnrichStore()
	fresh.held = store.held
	if _, err := LoadCVERecords(ctx, fresh, quiet(), EnrichOptions{WorkDir: work}); err == nil || strings.Contains(fresh.did(), "records") {
		t.Errorf("a file over its bound: err %v, calls %s", err, fresh.did())
	}
	if left, _ := os.ReadDir(work); len(left) != 0 {
		t.Errorf("a refused download left %d entries behind", len(left))
	}
}

// The operator's confirmation (summary/70, 5.3): the source's CURRENT file
// is fetched and measured against the store, the count is shown, and only
// a yes applies it, without the guard. One hold of the source's lock spans
// the fetch, the measurement and the apply.
func TestConfirmSource(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, kevBody) }))
	t.Cleanup(srv.Close)
	pointAt(t, &kevCatalogueURL, srv.URL+"/kev.json")
	ctx := context.Background()
	opts := EnrichOptions{Guard: db.ClearGuard{Share: 0.05, Min: 20}}

	store := newFakeEnrichStore()
	// The file is the one already applied: a confirmation reads it anyway.
	store.state[db.SourceKEV] = db.AdvisorySourceState{Stamp: "2026.11.27", HeldClears: 0}
	store.result = db.AdvisoryFactLoad{HeldClears: 7}
	var guards []db.ClearGuard
	store.onSnapshot = func(g db.ClearGuard) { guards = append(guards, g) }
	var shown []string
	out, err := ConfirmSource(ctx, store, quiet(), db.SourceKEV, opts, func(stamp string, wouldClear int) bool {
		shown = append(shown, fmt.Sprintf("%s/%d", stamp, wouldClear))
		return false
	})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(shown, []string{"2026.11.27/7"}) {
		t.Errorf("the operator was shown %v, want the file and the measured count", shown)
	}
	if out.Skipped != EnrichDeclined || strings.Contains(store.did(), "record") {
		t.Errorf("a declined confirmation: %+v, calls %s; want nothing applied or recorded", out, store.did())
	}
	if len(guards) != 1 || !guards[0].MeasureOnly || guards[0].Confirmed {
		t.Errorf("a declined confirmation called the store with %+v, want one measurement", guards)
	}

	store.calls, guards = nil, nil
	if _, err := ConfirmSource(ctx, store, quiet(), db.SourceKEV, opts, func(string, int) bool { return true }); err != nil {
		t.Fatal(err)
	}
	if want := "lock,hold,snapshot,confirm,snapshot,confirm,record,release-hold,unlock"; store.did() != want {
		t.Errorf("a confirmed load: %s, want %s", store.did(), want)
	}
	if len(guards) != 2 || !guards[0].MeasureOnly || guards[1].MeasureOnly || !guards[1].Confirmed {
		t.Errorf("a confirmed load called the store with %+v, want a measurement and then a confirmed apply", guards)
	}
	if _, err := ConfirmSource(ctx, store, quiet(), db.SourceCVE, opts, func(string, int) bool { return true }); err == nil {
		t.Error("a source with nothing to confirm was accepted")
	}
}

// Live canaries (AVELOXIS_TEST_NETWORK=1): the real sources, through the
// real request path under the real address rule, read by the real parsers.
// The CVE file is about 700 MB and is not downloaded here: its canary reads
// the release entry and checks that the file the loader looks for is
// listed.
func TestLiveEnrichmentSources(t *testing.T) {
	skipUnlessNetwork(t)
	ctx := context.Background()
	t.Run("kev", func(t *testing.T) {
		store := newFakeEnrichStore()
		out, err := LoadKEV(ctx, store, quiet(), EnrichOptions{})
		if err != nil {
			t.Fatalf("live KEV load: %v", err)
		}
		if n := len(store.snapshot[db.SourceKEV]); n < 1000 || out.Stamp == "" {
			t.Errorf("live KEV: %d identifiers, version %q; the catalogue held 1,808 on 2026-11-27", n, out.Stamp)
		}
	})
	t.Run("epss", func(t *testing.T) {
		store := newFakeEnrichStore()
		store.held = []string{"CVE-2021-44228", "CVE-1999-0001"}
		if _, err := LoadEPSS(ctx, store, quiet(), EnrichOptions{}); err != nil {
			t.Fatalf("live EPSS load: %v", err)
		}
		if len(store.scores) != 2 || store.state[db.SourceEPSS].FileRows < 300000 {
			t.Errorf("live EPSS: scores %+v, rows %d; the file held 414,131 rows on 2026-11-28", store.scores, store.state[db.SourceEPSS].FileRows)
		}
	})
	t.Run("euvd", func(t *testing.T) {
		q := url.Values{"exploited": {"true"}, "size": {"5"}, "page": {"0"}}
		body, err := fetchEnrichmentBytes(ctx, euvdSearchURL+"?"+q.Encode(), euvdPageMaxBytes)
		if err != nil {
			t.Fatalf("live EUVD page: %v", err)
		}
		p, err := enrich.ParseEUVDPage(bytes.NewReader(body))
		if err != nil || p.Items != 5 || p.Total < 1000 {
			t.Errorf("live EUVD page: %+v, %v; the list held 1,827 entries on 2026-11-28", p, err)
		}
	})
	t.Run("euvd file", func(t *testing.T) {
		body, err := fetchEnrichmentBytes(ctx, euvdDumpURL, euvdDumpMaxBytes)
		if err != nil {
			t.Fatalf("live EUVD file: %v", err)
		}
		// The parser refuses a file with no entry, so its own checks are
		// the floor: the file states no count to hold it to.
		d, err := enrich.ParseEUVDDump(bytes.NewReader(body))
		if err != nil || d.Entries < 1 || len(d.IDs) < 1 {
			t.Errorf("live EUVD file: %d entries, %d identifiers, %v; the file held 1,829 entries on 2026-11-29", d.Entries, len(d.IDs), err)
		}
	})
	t.Run("osv modified list", func(t *testing.T) {
		// PyPI's list is about 1 MB; a month of it is a few hundred lines.
		entries, newest, found, err := ReadModifiedSince(ctx, "PyPI", time.Now().Add(-30*24*time.Hour))
		if err != nil || !found || newest.IsZero() {
			t.Fatalf("live modified list: found %v, newest %v, err %v", found, newest, err)
		}
		if len(entries) == 0 || len(entries) > 20000 {
			t.Errorf("live modified list: %d entries in the last thirty days (it carried 69 a week on 2026-11-28)", len(entries))
		}
		if _, _, found, err = ReadModifiedSince(ctx, "Bioconductor", time.Now()); err != nil {
			t.Errorf("an ecosystem with no list: found %v, err %v; want no error", found, err)
		}
	})
	t.Run("cve release entry", func(t *testing.T) {
		body, err := fetchRegistryJSON(withRegistryBodyLimit(ctx, cveReleaseListBytes), cveReleaseLatestURL,
			"Accept: application/vnd.github+json", "X-GitHub-Api-Version: "+platform.GitHubAPIVersion)
		if err != nil {
			t.Fatalf("live CVE release entry: %v", err)
		}
		if !bytes.Contains(body, []byte(cveAllRecordsSuffix)) {
			t.Errorf("the latest release lists no file named *%s; the loader would find nothing", cveAllRecordsSuffix)
		}
	})
}

// An EUVD list that states no entry is not a snapshot (review round 1, A4):
// applied, it would clear every assertion the source holds.
func TestLoadEUVDRefusesAnEmptyList(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// The list's file is whole here, and does not make the empty
		// list a snapshot: its identifiers are added, nothing clears.
		if r.URL.Path == "/api/kev/dump" {
			_, _ = io.WriteString(w, `[{"cveId":"CVE-2026-0001","euvdId":"EUVD-1"}]`)
			return
		}
		_, _ = io.WriteString(w, `{"items":[],"total":0}`)
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &euvdSearchURL, srv.URL+"/api/search")
	pointAt(t, &euvdDumpURL, srv.URL+"/api/kev/dump")
	store := newFakeEnrichStore()
	_, err := LoadEUVD(context.Background(), store, quiet(), EnrichOptions{})
	if !errors.Is(err, enrich.ErrInconsistent) {
		t.Errorf("an empty list: %v, want it refused as inconsistent", err)
	}
	if _, applied := store.snapshot[db.SourceEUVD]; applied {
		t.Error("an empty list was applied as a snapshot: every assertion of the source would be cleared")
	}
	if got, want := store.added[db.SourceEUVD], []string{"CVE-2026-0001", "EUVD-1"}; !reflect.DeepEqual(got, want) {
		t.Errorf("an empty list beside a whole file added %v, want the file's identifiers %v", got, want)
	}
}

// euvdFixture serves the list's file and its pages, each of which a case
// can break. The walk reads entries 1 and 2 (the second with a GHSA alias
// the file does not carry); the file lists entries 1 to 3, the third by
// its CVE alone.
type euvdFixture struct {
	mu sync.Mutex
	// dump is the file's body; dumpStatus, when not 0, is answered instead.
	dump       string
	dumpStatus int
	// failPage is the page answered 502; "" for none.
	failPage string
	// pages are the walk's pages by number.
	pages map[string]string
	// onDump runs when the file is asked for, before it is answered.
	onDump func()
	asked  []string
}

func newEUVDFixture(t *testing.T) *euvdFixture {
	t.Helper()
	f := &euvdFixture{dump: `[
	 {"cveId":"CVE-2026-0001","euvdId":"EUVD-1","sources":["cisa_kev"]},
	 {"cveId":"CVE-2026-0002","euvdId":"EUVD-2","sources":["enisa"]},
	 {"cveId":"CVE-2026-0003","vendorProject":"v"}]`}
	f.pages = map[string]string{
		"0": `{"items":[{"id":"EUVD-1","aliases":"CVE-2026-0001\n"}],"total":2}`,
		"1": `{"items":[{"id":"EUVD-2","aliases":"GHSA-x\nCVE-2026-0002\n"}],"total":2}`,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		dump, dumpStatus, failPage, onDump := f.dump, f.dumpStatus, f.failPage, f.onDump
		pageBody := f.pages[r.URL.Query().Get("page")]
		f.asked = append(f.asked, r.URL.Path+"?"+r.URL.Query().Get("page"))
		f.mu.Unlock()
		switch r.URL.Path {
		case "/api/kev/dump":
			if onDump != nil {
				onDump()
			}
			if dumpStatus != 0 {
				http.Error(w, "no", dumpStatus)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, dump)
		case "/api/search":
			page := r.URL.Query().Get("page")
			if page == failPage {
				http.Error(w, "no", http.StatusBadGateway)
				return
			}
			_, _ = io.WriteString(w, pageBody)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &euvdSearchURL, srv.URL+"/api/search")
	pointAt(t, &euvdDumpURL, srv.URL+"/api/kev/dump")
	oldSize := euvdPageSize
	euvdPageSize = 1
	t.Cleanup(func() { euvdPageSize = oldSize })
	return f
}

// warnings is a logger that keeps what is logged at WARN and above.
func warnings() (*slog.Logger, *bytes.Buffer) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelWarn})), &buf
}

var (
	euvdWalkIDs = []string{"CVE-2026-0001", "CVE-2026-0002", "EUVD-1", "EUVD-2", "GHSA-x"}
	euvdBothIDs = []string{"CVE-2026-0001", "CVE-2026-0002", "CVE-2026-0003", "EUVD-1", "EUVD-2", "GHSA-x"}
	euvdFileIDs = []string{"CVE-2026-0001", "CVE-2026-0002", "CVE-2026-0003", "EUVD-1", "EUVD-2"}
)

func sortedIDs(ids []string) []string {
	out := append([]string{}, ids...)
	sort.Strings(out)
	return out
}

// The file read and the walk complete: the snapshot is the union. The file
// gives the entry the walk did not show; the walk gives the GHSA alias the
// file does not carry. The file is asked for once, before the first page.
func TestLoadEUVDSnapshotsTheUnionOfTheFileAndTheWalk(t *testing.T) {
	f := newEUVDFixture(t)
	store := newFakeEnrichStore()
	logger, logged := warnings()
	guard := db.ClearGuard{Share: 0.25, Min: 3}
	out, err := LoadEUVD(context.Background(), store, logger, EnrichOptions{Guard: guard})
	if err != nil {
		t.Fatal(err)
	}
	if got := sortedIDs(store.snapshot[db.SourceEUVD]); !reflect.DeepEqual(got, euvdBothIDs) {
		t.Errorf("snapshot = %v, want the union %v", got, euvdBothIDs)
	}
	if store.guard != guard {
		t.Errorf("the guard handed to the store is %+v, want the caller's %+v", store.guard, guard)
	}
	if _, added := store.added[db.SourceEUVD]; added {
		t.Errorf("a complete load also added assertions: %s", store.did())
	}
	if want := []string{"/api/kev/dump?", "/api/search?0", "/api/search?1"}; !reflect.DeepEqual(f.asked, want) {
		t.Errorf("asked %v, want the file once and then the pages: %v", f.asked, want)
	}
	// The stamp and the rows keep the walk's meaning.
	if st := store.state[db.SourceEUVD]; out.Stamp != "2 entries" || st.Stamp != "2 entries" || st.FileRows != 2 {
		t.Errorf("stamp %q, stored %q with %d rows; want the walk's total and items (2 entries, 2)", out.Stamp, st.Stamp, st.FileRows)
	}
	if out.Note != "" || logged.Len() != 0 {
		t.Errorf("a load that read both: note %q, logged %q; want neither", out.Note, logged.String())
	}
}

// The walk fails part-way with the file read: every entry is at least
// asserted by its CVE (the file's identifiers), with what the walk read (an
// alias only a page carries is kept); nothing is cleared and the load fails
// with the walk's error.
func TestLoadEUVDAddsTheFileWhenTheWalkFails(t *testing.T) {
	short := `{"items":[],"total":2}`
	for name, tc := range map[string]struct {
		breakWalk func(f *euvdFixture)
		want      []string
		isWalkErr func(error) bool
	}{
		"the first page fails": {func(f *euvdFixture) { f.failPage = "0" }, euvdFileIDs, isRegistryStatus(http.StatusBadGateway)},
		"a later page fails": {func(f *euvdFixture) {
			f.pages["0"], f.pages["1"] = f.pages["1"], f.pages["0"] // the GHSA alias is on the page read
			f.failPage = "1"
		}, euvdBothIDs, isRegistryStatus(http.StatusBadGateway)},
		"the list shrinks under the walk": {func(f *euvdFixture) { f.pages["0"], f.pages["1"] = f.pages["1"], short }, euvdBothIDs,
			func(err error) bool { return errors.Is(err, enrich.ErrInconsistent) }},
		"a page is not a page": {func(f *euvdFixture) { f.pages["1"] = "<html>maintenance</html>" }, euvdFileIDs,
			func(err error) bool { return errors.Is(err, enrich.ErrInconsistent) }},
	} {
		t.Run(name, func(t *testing.T) {
			f := newEUVDFixture(t)
			tc.breakWalk(f)
			store := newFakeEnrichStore()
			out, err := LoadEUVD(context.Background(), store, quiet(), EnrichOptions{})
			if err == nil || !tc.isWalkErr(err) {
				t.Fatalf("err = %v, want the walk's own failure", err)
			}
			if got := sortedIDs(store.added[db.SourceEUVD]); !reflect.DeepEqual(got, tc.want) {
				t.Errorf("added %v, want the file's identifiers with what the walk read: %v", got, tc.want)
			}
			// The addition is made under the lock's confirmation (VA-2).
			if store.did() != "lock,hold,confirm,add,unlock" {
				t.Errorf("calls %s; want one confirmed addition, no snapshot (nothing cleared), no recorded load", store.did())
			}
			if errors.Is(err, ErrEnrichApplyStopped) || errors.Is(err, ErrEnrichApplied) {
				t.Errorf("a failed walk reported a stage at or after the apply: %v", err)
			}
			if out.Stamp != "" || out.Note != "" {
				t.Errorf("a failed load reported the stamp %q and the note %q", out.Stamp, out.Note)
			}
		})
	}
}

// isRegistryStatus matches a request refused with that HTTP status.
func isRegistryStatus(status int) func(error) bool {
	return func(err error) bool {
		var se *registryStatusError
		return errors.As(err, &se) && se.status == status
	}
}

// The file fails and the walk completes: the walk alone is the snapshot,
// the load succeeds, and both the outcome and one WARN say the file was not
// read. An optional attempt is never terminal.
func TestLoadEUVDWithoutTheFileSnapshotsTheWalkAndSaysSo(t *testing.T) {
	for name, breakFile := range map[string]func(f *euvdFixture){
		"the fetch is refused":     func(f *euvdFixture) { f.dumpStatus = http.StatusBadGateway },
		"the file is gone":         func(f *euvdFixture) { f.dumpStatus = http.StatusNotFound },
		"the body is not the file": func(f *euvdFixture) { f.dump = `{"items":[],"total":0}` },
		"the file is empty":        func(f *euvdFixture) { f.dump = `[]` },
		"an entry names no CVE":    func(f *euvdFixture) { f.dump = `[{"cveId":"<html>"}]` },
		"the file is over its bound": func(f *euvdFixture) {
			f.dump = `[{"cveId":"CVE-2026-0001","product":"` + strings.Repeat("x", 4096) + `"}]`
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newEUVDFixture(t)
			breakFile(f)
			if name == "the file is over its bound" {
				old := euvdDumpMaxBytes
				euvdDumpMaxBytes = 1024
				t.Cleanup(func() { euvdDumpMaxBytes = old })
			}
			store := newFakeEnrichStore()
			logger, logged := warnings()
			out, err := LoadEUVD(context.Background(), store, logger, EnrichOptions{})
			if err != nil {
				t.Fatalf("the file's failure failed the load: %v", err)
			}
			if got := sortedIDs(store.snapshot[db.SourceEUVD]); !reflect.DeepEqual(got, euvdWalkIDs) {
				t.Errorf("snapshot = %v, want the walk alone %v", got, euvdWalkIDs)
			}
			if store.did() != "lock,hold,confirm,snapshot,confirm,record,release-hold,unlock" {
				t.Errorf("calls %s; want an ordinary recorded snapshot", store.did())
			}
			if out.Note != EnrichEUVDFileNotRead {
				t.Errorf("outcome note %q, want %q", out.Note, EnrichEUVDFileNotRead)
			}
			if n := strings.Count(logged.String(), "level=WARN"); n != 1 || !strings.Contains(logged.String(), "reason=") || strings.Contains(logged.String(), "level=ERROR") {
				t.Errorf("logged %q; want one WARN naming the reason and no ERROR", logged.String())
			}
		})
	}
}

// Both fail: the walk's failure path with what the walk read; the file
// gave nothing.
func TestLoadEUVDWithNeitherAddsWhatTheWalkRead(t *testing.T) {
	f := newEUVDFixture(t)
	f.dumpStatus, f.failPage = http.StatusBadGateway, "1"
	store := newFakeEnrichStore()
	_, err := LoadEUVD(context.Background(), store, quiet(), EnrichOptions{})
	if !isRegistryStatus(http.StatusBadGateway)(err) {
		t.Fatalf("err = %v, want the walk's failure (the page's 502)", err)
	}
	if got, want := store.added[db.SourceEUVD], []string{"EUVD-1", "CVE-2026-0001"}; !reflect.DeepEqual(got, want) {
		t.Errorf("added %v, want the first page's identifiers %v", got, want)
	}
	if store.did() != "lock,hold,confirm,add,unlock" {
		t.Errorf("calls %s; want one confirmed addition and no snapshot", store.did())
	}

	// With nothing read at all, nothing is asked of the store.
	f.failPage = "0"
	store = newFakeEnrichStore()
	if _, err := LoadEUVD(context.Background(), store, quiet(), EnrichOptions{}); err == nil {
		t.Error("a load that read nothing reported no error")
	}
	if store.did() != "lock,hold,unlock" {
		t.Errorf("calls %s; want nothing added and nothing applied", store.did())
	}
}

// A shutdown while the file is fetched is not the file's failure: nothing
// is logged as one, no page is asked for, and nothing reaches the store.
func TestLoadEUVDStopsAtAShutdownDuringTheFile(t *testing.T) {
	f := newEUVDFixture(t)
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	f.onDump = cancel
	f.dumpStatus = http.StatusBadGateway
	store := newFakeEnrichStore()
	logger, logged := warnings()
	_, err := LoadEUVD(ctx, store, logger, EnrichOptions{})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want the shutdown", err)
	}
	if logged.Len() != 0 {
		t.Errorf("a shutdown was logged as a failure: %q", logged.String())
	}
	f.mu.Lock()
	asked := append([]string{}, f.asked...)
	f.mu.Unlock()
	if !reflect.DeepEqual(asked, []string{"/api/kev/dump?"}) {
		t.Errorf("asked %v after the shutdown, want the file alone", asked)
	}
	if store.did() != "lock,hold,unlock" {
		t.Errorf("calls %s; want nothing added and nothing applied", store.did())
	}
}

// A confirmation is refused for a catalogue the configuration does not
// list, before anything is contacted (review round 1, A3): EUVD is off by
// default, and `advisory-sources confirm euvd` walked it, added assertions
// and left a hold that no plan ends.
func TestConfirmSourceRefusesACatalogueThatIsNotConfigured(t *testing.T) {
	contacted := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		contacted++
		_, _ = io.WriteString(w, `{"items":[],"total":0}`)
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &euvdSearchURL, srv.URL+"/api/search")
	store := newFakeEnrichStore()
	asked := false
	_, err := ConfirmSource(context.Background(), store, quiet(), db.SourceEUVD, EnrichOptions{Catalogues: []string{db.SourceKEV}},
		func(string, int) bool { asked = true; return true })
	if err == nil || !strings.Contains(err.Error(), "exploited_catalogues") {
		t.Errorf("confirming a catalogue that is not configured: %v, want a refusal that names the setting", err)
	}
	if contacted != 0 || asked || len(store.added[db.SourceEUVD]) != 0 {
		t.Errorf("the refusal contacted the source %d time(s), asked the operator %v, added %v; want none of the three", contacted, asked, store.added[db.SourceEUVD])
	}
	// The rule is every catalogue's, not EUVD's alone (review round 2: a
	// check narrowed to EUVD passed this test), and the scores' too.
	for _, c := range []struct {
		source string
		opts   EnrichOptions
		names  string
	}{
		{db.SourceKEV, EnrichOptions{Catalogues: []string{}}, "exploited_catalogues"},
		{db.SourceEPSS, EnrichOptions{Catalogues: []string{db.SourceKEV}, EPSSOff: true}, "epss_scores"},
	} {
		before := len(store.calls)
		_, err := ConfirmSource(context.Background(), store, quiet(), c.source, c.opts, func(string, int) bool { asked = true; return true })
		if err == nil || !strings.Contains(err.Error(), c.names) || !strings.Contains(err.Error(), "nothing was contacted") {
			t.Errorf("confirming %s while it is switched off: %v, want a refusal that names %s", c.source, err, c.names)
		}
		if asked || len(store.added[c.source]) != 0 || len(store.calls) != before {
			t.Errorf("the refusal of %s asked the operator %v, added %v, made store calls %v; want none", c.source, asked, store.added[c.source], store.calls[before:])
		}
	}
	// With the catalogue configured the same call goes on to the source.
	if _, err := ConfirmSource(context.Background(), store, quiet(), db.SourceEUVD, EnrichOptions{Catalogues: []string{db.SourceKEV, db.SourceEUVD}},
		func(string, int) bool { return true }); contacted == 0 {
		t.Errorf("a configured catalogue was not contacted (%v)", err)
	}
}

// Held removals are said at ERROR with the command that releases them
// (review round 6: nothing read the line, and it is the only way serve
// tells the operator that facts may be stale).
func TestALoadWithHeldRemovalsSaysSoAndNamesTheCommand(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, kevBody) }))
	t.Cleanup(srv.Close)
	pointAt(t, &kevCatalogueURL, srv.URL+"/kev.json")
	for _, held := range []int{7, 0} {
		store := newFakeEnrichStore()
		store.result = db.AdvisoryFactLoad{HeldClears: held}
		var buf bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelError}))
		if _, err := LoadKEV(context.Background(), store, logger, EnrichOptions{Guard: db.ClearGuard{Share: 0.05, Min: 20}}); err != nil {
			t.Fatal(err)
		}
		said := strings.Contains(buf.String(), "HELD") && strings.Contains(buf.String(), "aveloxis advisory-sources confirm "+db.SourceKEV) &&
			strings.Contains(buf.String(), "removals_held=7")
		if held > 0 && !said {
			t.Errorf("a load with %d removals held logged at ERROR: %q; want the hold, the count and the confirm command", held, buf.String())
		}
		if held == 0 && buf.Len() != 0 {
			t.Errorf("a load with nothing held logged at ERROR: %q", buf.String())
		}
	}
}

// An EUVD load whose source lock is already lost, and whose walk then
// fails, writes nothing: what the file and the walk did read is added only
// under the lock's confirmation, as a whole file is applied (VA-2, round 1
// of the chunk-2 review: the reader added it before any confirmation).
func TestAnEUVDLoadThatLostItsLockAddsNothingFromAFailedWalk(t *testing.T) {
	f := newEUVDFixture(t)
	f.failPage = "0"
	store := newFakeEnrichStore()
	store.lostAt = 1 // every confirmation fails: the lock is gone
	_, err := LoadEUVD(context.Background(), store, quiet(), EnrichOptions{})
	if err == nil {
		t.Fatal("the load did not fail")
	}
	if len(store.added[db.SourceEUVD]) > 0 || strings.Contains(store.did(), "add") {
		t.Fatalf("a load holding no lock wrote additions: calls %s, added %v", store.did(), store.added[db.SourceEUVD])
	}
	if store.did() != "lock,hold,confirm,unlock" {
		t.Errorf("calls %s; want the confirmation refused and nothing written", store.did())
	}
	if !strings.Contains(err.Error(), "could not be confirmed held") {
		t.Errorf("the error does not say the additions were left for the lock: %v", err)
	}
}

// R2L-5: a load whose source lock cannot be confirmed held applies
// nothing when that is before the apply, and records nothing when it is
// after (the next load applies the file again); both fail the load, and the
// lock is released either way. The error carries the stage (VA-3, round 1
// of the chunk-2 review): before the apply, neither sentinel (nothing was
// applied); after it, ErrEnrichApplied (the file was applied, clears
// included); an apply that fails, ErrEnrichApplyStopped.
func TestALoadStopsWhereItsSourceLockIsLost(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, kevBody)
	}))
	t.Cleanup(srv.Close)
	pointAt(t, &kevCatalogueURL, srv.URL)
	for _, c := range []struct {
		lostAt   int
		applyErr error
		calls    string
		stage    error // nil: neither sentinel
	}{
		{1, nil, "lock,hold,confirm,unlock", nil},
		{2, nil, "lock,hold,confirm,snapshot,confirm,unlock", ErrEnrichApplied},
		{0, errors.New("the third batch failed"), "lock,hold,confirm,snapshot,unlock", ErrEnrichApplyStopped},
	} {
		store := newFakeEnrichStore()
		store.lostAt, store.applyErr = c.lostAt, c.applyErr
		_, err := LoadKEV(context.Background(), store, quiet(), EnrichOptions{})
		if err == nil {
			t.Errorf("the lock lost at confirmation %d, apply error %v: the load did not fail", c.lostAt, c.applyErr)
			continue
		}
		if store.did() != c.calls {
			t.Errorf("the lock lost at confirmation %d: calls %s, want %s", c.lostAt, store.did(), c.calls)
		}
		if st := store.state[db.SourceKEV]; st.Stamp != "" {
			t.Errorf("the lock lost at confirmation %d: the file %q was recorded as applied", c.lostAt, st.Stamp)
		}
		for _, sentinel := range []error{ErrEnrichApplied, ErrEnrichApplyStopped} {
			if got, want := errors.Is(err, sentinel), sentinel == c.stage; got != want {
				t.Errorf("the lock lost at confirmation %d, apply error %v: errors.Is(err, %q) = %v, want %v (err: %v)",
					c.lostAt, c.applyErr, sentinel, got, want, err)
			}
		}
		if c.applyErr != nil && !errors.Is(err, c.applyErr) {
			t.Errorf("the apply's own error is lost: %v", err)
		}
	}
}
