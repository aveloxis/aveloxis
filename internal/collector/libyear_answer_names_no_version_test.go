// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// A registry's 200 answer that names no version of the package says nothing
// about the package: an error body served with a 200, a changed response
// shape, a proxy's placeholder. Seven resolvers (npm, PyPI, the Go proxy,
// crates.io, RubyGems, NuGet, pub.dev) used to build a row from such a body,
// with an empty latest version. The row was stored as a registry's answer
// (data_source "package registry", status no_release_date or no_version),
// reused for a day, and logged nowhere. Packagist, Hex, Hackage, CRAN and
// Maven already treated an unexpected shape as a failure without an answer
// (0.29.156). The seven now do the same: the lookup fails, is not cached and
// is counted on the failures WARN; its row is stored lookup_failed.
//
// One 200 answer with no version IS an answer: npm's document for a package
// that was unpublished. It is the registry saying the package is gone, so it
// is the registry's "not found".

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// npmUnpublishedAnswer is what registry.npmjs.org answers, with HTTP 200, for
// a package whose every version was unpublished: no dist-tags and no
// versions, and a time map whose "unpublished" entry is an object. Captured
// 2026-12-22 with one GET of https://registry.npmjs.org/micro-tree (the
// package npm/cli issue 8194 documents as unpublished), whole and unchanged.
const npmUnpublishedAnswer = `{"_id":"micro-tree","name":"micro-tree","time":{"created":"2018-09-19T08:09:01.031Z","1.0.0":"2018-09-19T08:09:01.167Z","modified":"2019-04-30T18:27:56.765Z","1.0.1":"2018-09-24T10:59:54.850Z","1.0.2":"2018-09-24T11:08:01.430Z","1.0.3":"2018-09-27T09:57:38.081Z","1.0.4":"2018-09-27T14:39:43.326Z","1.0.5":"2018-10-01T10:10:20.141Z","1.0.6":"2018-10-02T09:08:04.991Z","1.1.0":"2018-10-09T10:33:26.354Z","1.2.0":"2019-03-01T09:26:32.894Z","unpublished":{"time":"2019-04-30T18:27:56.765Z","versions":["1.0.0","1.0.1","1.0.2","1.0.3","1.0.4","1.0.5","1.0.6","1.1.0","1.2.0"]}}}`

// noVersionRegistry is one of the seven resolvers with its inputs.
type noVersionRegistry struct {
	manager string
	base    *string
	resolve func(context.Context, model.LibyearDep) (*model.LibyearRow, error)
	dep     model.LibyearDep
	// existing is the registry's answer for a package it has: a file of
	// testdata/registries (captured live, trimmed without reshaping), or
	// for npm, which has no captured file, a body of the registry's shape.
	existing string
	// noVersion are 200 bodies that name no version: the empty object or
	// array, the registry's own error body, and the registry's shape with
	// its version fields empty.
	noVersion []string
	// listOnly are 200 bodies that list versions and name no latest one
	// (none where the endpoint holds no list apart from the latest). The
	// registry answered about the package, so the row is kept as before.
	listOnly []string
}

func noVersionRegistries() []noVersionRegistry {
	return []noVersionRegistry{
		{"npm", &npmRegistryBase, resolveNPMLibyear, model.LibyearDep{Name: "left-pad", Version: "1.0.0", Manager: "npm"}, "",
			[]string{`{}`, `{"error":"Not found"}`, `{"dist-tags":{},"versions":{},"time":{"created":"2018-09-19T08:09:01.031Z","modified":"2019-04-30T18:27:56.765Z"}}`},
			// Either list is one: the versions object, or the dated versions.
			[]string{`{"versions":{"1.0.0":{"name":"left-pad"}},"time":{"1.0.0":"2021-01-01T00:00:00.000Z"}}`,
				`{"versions":{"1.0.0":{"name":"left-pad"}}}`, `{"time":{"created":"2021-01-01T00:00:00.000Z","1.0.0":"2021-01-01T00:00:00.000Z"}}`}},
		{"pypi", &pypiRegistryBase, resolvePyPILibyear, model.LibyearDep{Name: "flask", Version: "2.0.1", Manager: "pypi"}, "pypi_flask.json",
			[]string{`{}`, `{"message":"Not Found"}`, `{"info":{},"releases":{}}`},
			[]string{`{"info":{},"releases":{"2.0.1":[{"upload_time":"2021-05-21T20:05:53"}]}}`}},
		{"go", &goProxyBase, resolveGoLibyear, model.LibyearDep{Name: "github.com/spf13/cobra", Version: "v1.8.0", Manager: "go"}, "goproxy_cobra_latest.json",
			[]string{`{}`, `{"Version":"","Time":""}`, `{"error":"not found"}`}, nil},
		{"cargo", &cratesRegistryBase, resolveCargoLibyear, model.LibyearDep{Name: "serde", Version: "1.0.229", Manager: "cargo"}, "crates_serde.json",
			[]string{`{}`, `{"errors":[{"detail":"crate does not exist"}]}`, `{"crate":{},"versions":[]}`},
			[]string{`{"crate":{"id":"serde"},"versions":[{"num":"1.0.229","created_at":"2026-01-01T00:00:00Z","license":"MIT"}]}`}},
		{"rubygems", &rubygemsRegistryBase, resolveRubyGemsLibyear, model.LibyearDep{Name: "rails", Version: "7.0.0", Manager: "rubygems"}, "rubygems_rails.json",
			[]string{`[]`, `[{}]`, `[{"number":"","created_at":"2026-03-24T20:27:42.098Z"}]`}, nil},
		{"nuget", &nugetRegistryBase, resolveNuGetLibyear, model.LibyearDep{Name: "Newtonsoft.Json", Version: "13.0.1", Manager: "nuget"}, "nuget_newtonsoft.json",
			[]string{`{}`, `{"items":[]}`, `{"items":[{"@id":"x","items":[]}]}`, `{"items":[{"@id":"x","items":[{"catalogEntry":{}}]}]}`},
			// Every version unlisted: the package is there and has no latest.
			[]string{`{"items":[{"@id":"x","items":[{"catalogEntry":{"version":"13.0.1","published":"1900-01-01T00:00:00+00:00","listed":false}}]}]}`}},
		{"pub", &pubDevRegistryBase, resolvePubDevLibyear, model.LibyearDep{Name: "http", Version: "0.2.8+2", Manager: "pub"}, "pubdev_http.json",
			[]string{`{}`, `{"error":{"code":"NotFound","message":"Could not find package."}}`, `{"name":"http","latest":{},"versions":[]}`},
			[]string{`{"name":"http","versions":[{"version":"0.2.8+2","published":"2013-01-01T00:00:00.000Z"}]}`}},
	}
}

// serveBody is a registry that answers every request with status and body,
// and counts the requests.
func serveBody(t *testing.T, status int, body string) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var asked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		asked.Add(1)
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv, &asked
}

func TestARegistryAnswerThatNamesNoVersionIsNoAnswer(t *testing.T) {
	ctx := context.Background()
	for _, r := range noVersionRegistries() {
		t.Run(r.manager, func(t *testing.T) {
			// A package the registry has: a row that names its latest
			// version, as before.
			existing := npmAnswer
			if r.existing != "" {
				data, err := os.ReadFile("testdata/registries/" + r.existing)
				if err != nil {
					t.Fatal(err)
				}
				existing = string(data)
			}
			srv, _ := serveBody(t, http.StatusOK, existing)
			restore := swapBase(r.base, srv.URL)
			row, err := r.resolve(ctx, r.dep)
			restore()
			if err != nil || row == nil || row.LatestVersion == "" {
				t.Fatalf("a package the registry has: row %+v, err %v; want a row that names the latest version", row, err)
			}

			// A package the registry does not have. Each of the seven
			// answers 404; the body of an answer that is not a 2xx is never
			// read, so it is left empty here.
			srv, _ = serveBody(t, http.StatusNotFound, "")
			restore = swapBase(r.base, srv.URL)
			row, err = r.resolve(ctx, r.dep)
			restore()
			if row != nil || !registryAnsweredNotFound(err) || !isCacheableRegistryAnswer(err) {
				t.Errorf("a 404: row %+v, err %v; want the registry's not found, cacheable", row, err)
			}
			if got := libyearStatus(r.dep, nil, err); got != model.LibyearNotOnRegistry {
				t.Errorf("a 404: status %q, want not_on_registry", got)
			}

			// A 200 that names no version.
			for _, body := range r.noVersion {
				srv, asked := serveBody(t, http.StatusOK, body)
				restore := swapBase(r.base, srv.URL)
				row, err := r.resolve(ctx, r.dep)
				if err == nil {
					restore()
					t.Errorf("the answer %s gave a row (latest %q, status %q): an answer that names no version is not the package's answer",
						body, row.LatestVersion, libyearStatus(r.dep, row, nil))
					continue
				}
				if row != nil {
					t.Errorf("the answer %s gave a row beside its error: %+v", body, row)
				}
				if registryAnsweredNotFound(err) || isDefinitiveRegistryMiss(err) || isCacheableRegistryAnswer(err) {
					t.Errorf("the answer %s is typed as an answer (%v): an unexpected shape is not a \"no\", and must be asked again", body, err)
				}
				if got := libyearStatus(r.dep, nil, err); got != model.LibyearLookupFailed {
					t.Errorf("the answer %s: status %q, want lookup_failed", body, got)
				}
				if got := libyearMissLineOf(libyearStatus(r.dep, nil, err), err); got != libyearMissFailed {
					t.Errorf("the answer %s is counted on line %d, want the failures WARN", body, got)
				}
				if !strings.Contains(err.Error(), r.dep.Name) || !strings.Contains(err.Error(), "names no version") {
					t.Errorf("the answer %s: the error does not say what happened, or for which package: %v", body, err)
				}
				// Not cached: the next lookup asks the registry again.
				cache := newTTLCache[*model.LibyearRow](time.Hour)
				before := asked.Load()
				for range 2 {
					if _, err := resolveLibyearCached(ctx, cache, r.dep, r.resolve); err == nil {
						t.Errorf("the answer %s: a cached lookup gave no error", body)
					}
				}
				if got := asked.Load() - before; got < 2 {
					t.Errorf("the answer %s: the registry was asked %d times in two lookups; a failure without an answer is never cached", body, got)
				}
				if cache.len() != 0 {
					t.Errorf("the answer %s left %d cache entries", body, cache.len())
				}
				restore()
			}

			// A 200 that lists versions and names no latest: the registry
			// answered about the package. The row is kept, with no latest
			// version, as before.
			for _, body := range r.listOnly {
				srv, _ := serveBody(t, http.StatusOK, body)
				restore := swapBase(r.base, srv.URL)
				row, err := r.resolve(ctx, r.dep)
				restore()
				if err != nil || row == nil || row.LatestVersion != "" {
					t.Errorf("the answer %s: row %+v, err %v; want a row with no latest version (the registry listed the package's versions)", body, row, err)
				}
			}
		})
	}
}

// npm answers 200 for a package whose every version was unpublished. That is
// the registry saying the package is gone: its "not found", stored
// not_on_registry, cached, and counted on the INFO line. npm's own client
// reads the same document as a 404 ("Unpublished on ...").
func TestNPMUnpublishedPackageIsTheRegistrysNotFound(t *testing.T) {
	srv, asked := serveBody(t, http.StatusOK, npmUnpublishedAnswer)
	defer swapBase(&npmRegistryBase, srv.URL)()
	dep := model.LibyearDep{Name: "micro-tree", Version: "1.2.0", Manager: "npm"}
	row, err := resolveNPMLibyear(context.Background(), dep)
	if row != nil || err == nil {
		t.Fatalf("row %+v, err %v; want no row and the registry's not found", row, err)
	}
	if !registryAnsweredNotFound(err) || !isCacheableRegistryAnswer(err) {
		t.Errorf("err %v; want it to be the registry's not found, and cacheable", err)
	}
	if !strings.Contains(err.Error(), "unpublished") || !strings.Contains(err.Error(), "micro-tree") || !strings.Contains(err.Error(), "2019-04-30T18:27:56.765Z") {
		t.Errorf("the error does not say the package was unpublished, which package, or when: %v", err)
	}
	status := libyearStatus(dep, nil, err)
	if status != model.LibyearNotOnRegistry {
		t.Errorf("status %q, want not_on_registry", status)
	}
	if got := libyearMissLineOf(status, err); got != libyearMissNotOnRegistries {
		t.Errorf("counted on line %d, want the not-found INFO line", got)
	}
	// An answer, so it is cached: one request for two lookups.
	cache := newTTLCache[*model.LibyearRow](time.Hour)
	before := asked.Load()
	for range 2 {
		if _, err := resolveLibyearCached(context.Background(), cache, dep, resolveNPMLibyear); !registryAnsweredNotFound(err) {
			t.Errorf("a cached lookup: err %v", err)
		}
	}
	if got := asked.Load() - before; got != 1 {
		t.Errorf("the registry was asked %d times in two lookups, want 1", got)
	}

	// An unpublish record whose time is not a string names no time, and is
	// still the registry's not found.
	srv2, _ := serveBody(t, http.StatusOK, `{"name":"x","time":{"unpublished":{"versions":["1.0.0"]}}}`)
	defer swapBase(&npmRegistryBase, srv2.URL)()
	if _, err := resolveNPMLibyear(context.Background(), dep); !registryAnsweredNotFound(err) {
		t.Errorf("an unpublish record with no time: err %v, want the registry's not found", err)
	}
	// The record's time reaches the error only when it is a date: text from
	// a registry's body is not put on a log line unread.
	srvLong, _ := serveBody(t, http.StatusOK, `{"name":"x","time":{"unpublished":{"time":"`+strings.Repeat("x", 4096)+`"}}}`)
	defer swapBase(&npmRegistryBase, srvLong.URL)()
	if _, err := resolveNPMLibyear(context.Background(), dep); !registryAnsweredNotFound(err) || len(err.Error()) > 256 {
		t.Errorf("an unpublish record whose time is not a date: err of %d bytes (%.80v); want the registry's not found, without that text", len(fmt.Sprint(err)), err)
	}
	// "unpublished" that is not an object is no unpublish record: a
	// document with only that names no version.
	for _, body := range []string{`{"name":"x","time":{"unpublished":"2019-04-30T18:27:56.765Z"}}`, `{"name":"x","time":{"unpublished":null}}`} {
		srv, _ := serveBody(t, http.StatusOK, body)
		restore := swapBase(&npmRegistryBase, srv.URL)
		_, err := resolveNPMLibyear(context.Background(), dep)
		restore()
		if err == nil || registryAnsweredNotFound(err) || isCacheableRegistryAnswer(err) {
			t.Errorf("the answer %s: err %v, want a failure without an answer", body, err)
		}
	}
}
