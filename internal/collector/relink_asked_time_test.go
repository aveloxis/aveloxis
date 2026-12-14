// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A re-link pass uses an answer only if it was ASKED after the pass began,
// not if it was merely stored after (Copilot's review of PR #264, refining
// review round 2's R2-4 residual). A scan reads its asked time once, before
// its whole network phase, and stores each answer when its question
// settles, after earlier batches, retries and pages. The interleaving:
//
//	T0  a scan reads its asked time (the advisory change is not yet out)
//	T1  the drain has stored the change; the re-link pass begins
//	T2  the scan's later batch settles: stored at T2, asked at T0
//
// Judged by the stored time, every holder of the package in the pass used
// the T0 answer, its findings were confirmed unchanged, and the owed row
// was deleted: the change waited for each repository's next scan.
func TestARelinkPassReasksAnAnswerAskedBeforeItBegan(t *testing.T) {
	var mu sync.Mutex
	asked := 0
	reset := func() { mu.Lock(); asked = 0; mu.Unlock() }
	times := func() int { mu.Lock(); defer mu.Unlock(); return asked }
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		asked++
		mu.Unlock()
		_, _ = w.Write([]byte(`{"results":[{"vulns":[{"id":"GHSA-new"}]}]}`))
	}))
	defer srv.Close()
	old := osvBatchURL
	osvBatchURL = srv.URL
	defer func() { osvBatchURL = old }()

	purl := "pkg:npm/express@4.0.0"
	t0 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) // the scan's asked time
	t1 := t0.Add(time.Minute)                           // the pass begins
	t2 := t1.Add(time.Minute)                           // the scan's answer settles

	cache := NewOSVCache()
	cache.now = func() time.Time { return t2 }
	cache.putAnswer(purl, []string{"GHSA-old"}, t0)

	out, err := fetchOSVQueryAnswers(context.Background(), cache, []string{purl}, map[string]model.VulnScanTarget{}, &VulnerabilityResult{},
		osvFetchOptions{AskedAt: t2, BypassCache: true, FreshSince: t1})
	if err != nil {
		t.Fatal(err)
	}
	if n := times(); n != 1 {
		t.Errorf("OSV was asked %d times; an answer asked at T0, before the pass began at T1, must be asked again in the pass (it was stored at T2, after)", n)
	}
	if ids := out.IDs[purl]; len(ids) != 1 || ids[0] != "GHSA-new" {
		t.Errorf("the re-link held %v, want OSV's answer of the pass, GHSA-new", ids)
	}

	// Asked inside the pass (an earlier holder of the same package): used
	// again, OSV not asked. At the pass's very instant counts as inside.
	for _, at := range []time.Time{t1, t1.Add(time.Second)} {
		reset()
		cache := NewOSVCache()
		cache.now = func() time.Time { return t2 }
		cache.putAnswer(purl, []string{"GHSA-in-pass"}, at)
		out, err := fetchOSVQueryAnswers(context.Background(), cache, []string{purl}, map[string]model.VulnScanTarget{}, &VulnerabilityResult{},
			osvFetchOptions{AskedAt: t2, BypassCache: true, FreshSince: t1})
		if err != nil {
			t.Fatal(err)
		}
		if n := times(); n != 0 || len(out.IDs[purl]) != 1 || out.IDs[purl][0] != "GHSA-in-pass" {
			t.Errorf("asked at %v in a pass begun at %v: OSV asked %d times, held %v; want the pass's own answer used", at, t1, n, out.IDs[purl])
		}
		if got := out.AskedAt[purl]; !got.Equal(at) {
			t.Errorf("the answer used carries asked time %v, want its own %v", got, at)
		}
	}

	// An answer with no asked time (PutQuery) is never fresh for a pass.
	reset()
	cache = NewOSVCache()
	cache.now = func() time.Time { return t2 }
	cache.PutQuery(purl, []string{"GHSA-unknown-age"})
	if _, err := fetchOSVQueryAnswers(context.Background(), cache, []string{purl}, map[string]model.VulnScanTarget{}, &VulnerabilityResult{},
		osvFetchOptions{AskedAt: t2, BypassCache: true, FreshSince: t1}); err != nil {
		t.Fatal(err)
	}
	if n := times(); n != 1 {
		t.Errorf("an answer of unknown age was used by the pass (OSV asked %d times, want 1)", n)
	}
}

// A refusal OSV gave inside the pass is the pass's own answer too: it is
// cached with the scan's asked time, and a later holder of the package in
// the same pass is not sent again (the refusal is used), while a pass that
// began after it asks again.
func TestARelinkPassUsesARefusalItAskedFor(t *testing.T) {
	withRejectedQueryCap(t, 5)
	var mu sync.Mutex
	asked := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		asked++
		mu.Unlock()
		w.WriteHeader(http.StatusBadRequest)
		_, _ = w.Write([]byte(`{"code":3,"message":"error in query at index 0: bad"}`))
	}))
	defer srv.Close()
	old := osvBatchURL
	osvBatchURL = srv.URL
	defer func() { osvBatchURL = old }()

	purl := "pkg:npm/refused@1.0.0"
	t1 := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC) // the pass begins
	asks := func(cache *OSVCache, since time.Time) (int, bool) {
		mu.Lock()
		asked = 0
		mu.Unlock()
		out, err := fetchOSVQueryAnswers(context.Background(), cache, []string{purl}, map[string]model.VulnScanTarget{}, &VulnerabilityResult{},
			osvFetchOptions{AskedAt: t1.Add(time.Second), BypassCache: true, FreshSince: since})
		if err != nil {
			t.Fatal(err)
		}
		mu.Lock()
		defer mu.Unlock()
		return asked, out.Rejected[purl]
	}
	cache := NewOSVCache()
	if n, rejected := asks(cache, t1); n != 1 || !rejected {
		t.Fatalf("first holder: OSV asked %d times, rejected %v; want one refusal", n, rejected)
	}
	if n, rejected := asks(cache, t1); n != 0 || !rejected {
		t.Errorf("second holder of the same pass: OSV asked %d times, rejected %v; want the pass's refusal used", n, rejected)
	}
	if n, _ := asks(cache, t1.Add(time.Hour)); n != 1 {
		t.Errorf("a pass begun after the refusal was asked: OSV asked %d times, want 1", n)
	}
}
