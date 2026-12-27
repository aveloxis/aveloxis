// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// A caller that finds another caller already looking up the same key waits
// for that lookup and takes its answer. When that lookup panics, its key is
// released (libyear_cache_singleflight_test.go), and the callers that waited
// were handed nothing at all: no row and no error from the libyear cache,
// and an empty licence with no error from the Go licence cache, which reads
// as "the repository has no licence" and was counted nowhere. They are now
// handed a named error: a failed lookup, counted and sampled as one, never
// cached, and asked again at the next analysis.

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// waitForInflight blocks until key is in flight: one caller has leased it
// and is running its lookup.
func waitForInflight[V any](t *testing.T, cache *ttlCache[V], key string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		cache.mu.Lock()
		_, inflight := cache.inflight[key]
		cache.mu.Unlock()
		if inflight {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the key %q never went in flight", key)
		}
		time.Sleep(time.Millisecond)
	}
}

func TestResolveLibyearCachedHandsAWaiterAnErrorWhenTheLookupPanics(t *testing.T) {
	cache := newTTLCache[*model.LibyearRow](time.Hour)
	dep := model.LibyearDep{Name: "waited-for", Version: "1.0.0", Manager: "npm"}
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	resolve := func(context.Context, model.LibyearDep) (*model.LibyearRow, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
			panic("resolver bug")
		}
		return &model.LibyearRow{Name: dep.Name, LatestVersion: "2.0.0"}, nil
	}
	ownerPanic := make(chan any, 1)
	go func() {
		defer func() { ownerPanic <- recover() }()
		_, _ = resolveLibyearCached(context.Background(), cache, dep, resolve)
	}()
	<-entered
	waitForInflight(t, cache, libyearCacheKey(dep))

	type answer struct {
		row *model.LibyearRow
		err error
	}
	waiter := make(chan answer, 1)
	go func() {
		row, err := resolveLibyearCached(context.Background(), cache, dep, resolve)
		waiter <- answer{row, err}
	}()
	// The waiter must be waiting on the first call before it panics; with
	// the resolver held open it has nothing else to do but reach it.
	time.Sleep(50 * time.Millisecond)
	close(release)

	if got := <-ownerPanic; got == nil {
		t.Error("the panic must reach the caller that ran the lookup")
	}
	got := <-waiter
	if calls.Load() != 1 {
		t.Fatalf("the resolver ran %d times: the second caller did not wait on the first, and this test proves nothing", calls.Load())
	}
	if got.row != nil {
		t.Errorf("the waiter was handed a row: %+v", got.row)
	}
	if got.err == nil {
		t.Fatal("the waiter was handed no row and no error: nothing says its lookup failed")
	}
	if !errors.Is(got.err, errWaitedLookupPanicked) || !strings.Contains(got.err.Error(), "panicked") {
		t.Errorf("the waiter's error does not say what happened: %v", got.err)
	}
	// A failed lookup like any other: never an answer, never cached.
	if isCacheableRegistryAnswer(got.err) || registryAnsweredNotFound(got.err) {
		t.Errorf("the waiter's error is typed as an answer: %v", got.err)
	}
	if got := libyearStatus(dep, nil, got.err); got != model.LibyearLookupFailed {
		t.Errorf("status %q, want lookup_failed", got)
	}
	if cache.len() != 0 {
		t.Errorf("the panicked lookup left %d cache entries", cache.len())
	}
	// The next caller resolves afresh.
	row, err := resolveLibyearCached(context.Background(), cache, dep, resolve)
	if err != nil || row == nil || row.LatestVersion != "2.0.0" {
		t.Errorf("the next caller got (%+v, %v), want a fresh answer", row, err)
	}
}

// A resolver that returns no row and no error said nothing. The caller that
// ran it and a caller that waited on it are handed the same error, and
// nothing is cached.
func TestResolveLibyearCachedALookupThatReturnsNothingIsAnErrorForEveryCaller(t *testing.T) {
	cache := newTTLCache[*model.LibyearRow](time.Hour)
	dep := model.LibyearDep{Name: "says-nothing", Version: "1.0.0", Manager: "npm"}
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	resolve := func(context.Context, model.LibyearDep) (*model.LibyearRow, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return nil, nil
	}
	type answer struct {
		row *model.LibyearRow
		err error
	}
	owner, waiter := make(chan answer, 1), make(chan answer, 1)
	go func() {
		row, err := resolveLibyearCached(context.Background(), cache, dep, resolve)
		owner <- answer{row, err}
	}()
	<-entered
	waitForInflight(t, cache, libyearCacheKey(dep))
	go func() {
		row, err := resolveLibyearCached(context.Background(), cache, dep, resolve)
		waiter <- answer{row, err}
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)
	for who, ch := range map[string]chan answer{"the caller that ran the lookup": owner, "the caller that waited": waiter} {
		got := <-ch
		if got.row != nil || got.err == nil {
			t.Errorf("%s got (%+v, %v); want no row and an error", who, got.row, got.err)
			continue
		}
		if !errors.Is(got.err, errLibyearNoRowNoError) || !strings.Contains(got.err.Error(), "no row and no error") {
			t.Errorf("%s: the error does not say what happened: %v", who, got.err)
		}
		if isCacheableRegistryAnswer(got.err) {
			t.Errorf("%s: the error is typed as an answer: %v", who, got.err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("the resolver ran %d times, want once (the second caller must have waited)", calls.Load())
	}
	if cache.len() != 0 {
		t.Errorf("a lookup that said nothing left %d cache entries", cache.len())
	}
}

// The Go licence cache: a waiter on a lookup that panics used to get an
// empty licence and no error, which is the answer for a repository that has
// no licence. It gets an error, which the libyear loop counts on its licence
// WARN.
func TestGithubModuleLicenseHandsAWaiterAnErrorWhenTheLookupPanics(t *testing.T) {
	cache := newTTLCache[string](time.Hour)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	gh := &fakeGitHubAPI{answers: map[string]string{"/repos/waited/mod/license": `{"license":{"spdx_id":"MIT"}}`}, before: func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
			panic("client bug")
		}
	}}
	ownerPanic := make(chan any, 1)
	go func() {
		defer func() { ownerPanic <- recover() }()
		_, _ = githubModuleLicense(context.Background(), gh, cache, "github.com/waited/mod")
	}()
	<-entered
	waitForInflight(t, cache, "waited/mod")

	type answer struct {
		lic string
		err error
	}
	waiter := make(chan answer, 1)
	go func() {
		lic, err := githubModuleLicense(context.Background(), gh, cache, "github.com/waited/mod")
		waiter <- answer{lic, err}
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)

	if got := <-ownerPanic; got == nil {
		t.Error("the panic must reach the caller that ran the lookup")
	}
	got := <-waiter
	if calls.Load() != 1 {
		t.Fatalf("GitHub was asked %d times: the second caller did not wait on the first, and this test proves nothing", calls.Load())
	}
	if got.err == nil {
		t.Fatalf("the waiter was handed the licence %q and no error: an empty licence with no error means the repository has none", got.lic)
	}
	if got.lic != "" || !errors.Is(got.err, errWaitedLookupPanicked) || !strings.Contains(got.err.Error(), "panicked") {
		t.Errorf("the waiter got (%q, %v); want no licence and an error that says what happened", got.lic, got.err)
	}
	if cache.len() != 0 {
		t.Errorf("the panicked lookup left %d cache entries", cache.len())
	}
	// The next caller asks GitHub and gets the licence.
	if lic, err := githubModuleLicense(context.Background(), gh, cache, "github.com/waited/mod"); err != nil || lic != "MIT" {
		t.Errorf("the next caller got (%q, %v), want MIT", lic, err)
	}
}

// A definitive "no licence" is still an answer for a waiter: the empty
// licence, no error, and cached.
func TestGithubModuleLicenseAWaiterGetsADefinitiveEmptyAnswer(t *testing.T) {
	cache := newTTLCache[string](time.Hour)
	entered, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	// No answer in the table: the fake answers 404, the definitive "none".
	gh := &fakeGitHubAPI{before: func() {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
	}}
	type answer struct {
		lic string
		err error
	}
	owner, waiter := make(chan answer, 1), make(chan answer, 1)
	go func() {
		lic, err := githubModuleLicense(context.Background(), gh, cache, "github.com/nolicence/mod")
		owner <- answer{lic, err}
	}()
	<-entered
	waitForInflight(t, cache, "nolicence/mod")
	go func() {
		lic, err := githubModuleLicense(context.Background(), gh, cache, "github.com/nolicence/mod")
		waiter <- answer{lic, err}
	}()
	time.Sleep(50 * time.Millisecond)
	close(release)
	for who, ch := range map[string]chan answer{"the caller that ran the lookup": owner, "the caller that waited": waiter} {
		if got := <-ch; got.lic != "" || got.err != nil {
			t.Errorf("%s got (%q, %v); want the empty licence and no error", who, got.lic, got.err)
		}
	}
	if calls.Load() != 1 {
		t.Errorf("GitHub was asked %d times, want once", calls.Load())
	}
	if _, _, ok := cache.get("nolicence/mod"); !ok {
		t.Error("a definitive answer was not cached")
	}
}
