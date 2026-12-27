// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// Several Maven repositories can be configured, and the default list has
// two. An artifact is "not on a registry" only when every repository asked
// answered "not found". The error that says so used to be the LAST
// repository's answer alone, so the log's sample named one repository, and
// with one of two repositories broken it could name the healthy one. It now
// names every repository that answered, each with the URL asked.

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// mavenRepositoryAnswering is a Maven repository that answers every request
// for metadata with status and body.
func mavenRepositoryAnswering(t *testing.T, status int, body string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if status == http.StatusOK && strings.HasSuffix(r.URL.Path, ".pom") {
			w.Header().Set("Last-Modified", "Mon, 04 Jan 2021 00:00:00 GMT")
			return
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}))
	t.Cleanup(srv.Close)
	return srv
}

const (
	mavenMetadataWithVersions = `<metadata><groupId>org.example</groupId><artifactId>a</artifactId><versioning>` +
		`<latest>1.1</latest><release>1.1</release><versions><version>1.0</version><version>1.1</version></versions></versioning></metadata>`
	mavenMetadataNoVersions = `<metadata><groupId>org.example</groupId><artifactId>a</artifactId></metadata>`
	mavenMetadataPath       = "/org/example/a/maven-metadata.xml"
)

func TestMavenMissNamesEveryRepositoryThatAnsweredNotFound(t *testing.T) {
	dep := model.LibyearDep{Name: "org.example:a", Version: "1.0", Manager: "maven"}
	type repository struct {
		status int
		body   string
	}
	notFound, gone := repository{http.StatusNotFound, ""}, repository{http.StatusGone, ""}
	empty := repository{http.StatusOK, mavenMetadataNoVersions}
	broken, has := repository{http.StatusInternalServerError, ""}, repository{http.StatusOK, mavenMetadataWithVersions}

	for _, c := range []struct {
		name  string
		repos []repository
		// row: the artifact was found. notFoundAnswer: every repository
		// asked answered "not found". Neither: a failure without an answer.
		row, notFoundAnswer bool
		// words each repository's part of the error must hold, in order
		// ("" for a repository the error need not name).
		words []string
	}{
		{"both answer 404", []repository{notFound, notFound}, false, true, []string{"HTTP 404", "HTTP 404"}},
		{"404 and 410", []repository{notFound, gone}, false, true, []string{"HTTP 404", "HTTP 410"}},
		{"404, and metadata that lists no versions", []repository{notFound, empty}, false, true, []string{"HTTP 404", "lists no versions"}},
		{"metadata that lists no versions, and 404", []repository{empty, notFound}, false, true, []string{"lists no versions", "HTTP 404"}},
		{"three repositories", []repository{notFound, gone, empty}, false, true, []string{"HTTP 404", "HTTP 410", "lists no versions"}},
		// A repository that did not answer may have the artifact: a failed
		// lookup, and the failure is what is reported.
		{"404 and a server error", []repository{notFound, broken}, false, false, []string{"", "HTTP 500"}},
		{"a server error and 404", []repository{broken, notFound}, false, false, []string{"HTTP 500", ""}},
		{"the second repository has it", []repository{notFound, has}, true, false, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			var urls []string
			for _, r := range c.repos {
				urls = append(urls, mavenRepositoryAnswering(t, r.status, r.body).URL)
			}
			withMavenRepositories(t, urls...)
			row, err := resolveMavenLibyear(context.Background(), dep)
			if c.row {
				if err != nil || row == nil || row.LatestVersion != "1.1" {
					t.Fatalf("row %+v, err %v; want the second repository's answer", row, err)
				}
				return
			}
			if err == nil || row != nil {
				t.Fatalf("row %+v, err %v; want an error and no row", row, err)
			}
			if got := registryAnsweredNotFound(err); got != c.notFoundAnswer {
				t.Errorf("registryAnsweredNotFound = %v, want %v (%v)", got, c.notFoundAnswer, err)
			}
			if got := isCacheableRegistryAnswer(err); got != c.notFoundAnswer {
				t.Errorf("cacheable = %v, want %v (%v)", got, c.notFoundAnswer, err)
			}
			want := model.LibyearLookupFailed
			if c.notFoundAnswer {
				want = model.LibyearNotOnRegistry
			}
			if got := libyearStatus(dep, nil, err); got != want {
				t.Errorf("status %q, want %q", got, want)
			}
			// Each repository's part: the URL asked there, then its answer,
			// in the order the repositories are asked.
			msg, at := err.Error(), 0
			for i, words := range c.words {
				if words == "" {
					if strings.Contains(msg, urls[i]) {
						t.Errorf("the error names %s, a repository whose answer is not what it reports: %v", urls[i], err)
					}
					continue
				}
				u := strings.Index(msg[at:], urls[i]+mavenMetadataPath)
				if u < 0 {
					t.Fatalf("the error does not name repository %d (%s) after byte %d: %v", i+1, urls[i], at, err)
				}
				w := strings.Index(msg[at+u:], words)
				if w < 0 {
					t.Fatalf("the error does not give repository %d's answer (%q) after its URL: %v", i+1, words, err)
				}
				at += u + len(urls[i])
			}
		})
	}
}

// With one repository the miss is that repository's own answer, in the words
// it always had.
func TestMavenMissOfOneRepositoryIsItsOwnAnswer(t *testing.T) {
	srv := mavenRepositoryAnswering(t, http.StatusNotFound, "")
	withMavenRepositories(t, srv.URL)
	_, err := resolveMavenLibyear(context.Background(), model.LibyearDep{Name: "org.example:a", Version: "1.0", Manager: "maven"})
	if want := "registry " + srv.URL + mavenMetadataPath + ": HTTP 404"; err == nil || err.Error() != want {
		t.Errorf("err %v, want %q", err, want)
	}
	if !registryAnsweredNotFound(err) {
		t.Errorf("err %v is not the registry's not found", err)
	}
}

// The NuGet index answers 200 and names a page; the page itself answers
// 404. The index says the package is there, so the missing page is the
// registry failing, not the registry's "not found": the lookup fails without
// an answer and is asked again. It used to be stored as "not on the
// registry" and reused for a day.
func TestNuGetAListedPageThatIsNotFoundIsAFailure(t *testing.T) {
	for _, status := range []int{http.StatusNotFound, http.StatusGone} {
		var srv *httptest.Server
		srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/index.json") {
				_, _ = io.WriteString(w, `{"items":[{"@id":"`+srv.URL+`/page1.json","lower":"1.0.0","upper":"2.0.0"}]}`)
				return
			}
			w.WriteHeader(status)
		}))
		restore := swapBase(&nugetRegistryBase, srv.URL)
		dep := model.LibyearDep{Name: "Some.Package", Version: "1.0.0", Manager: "nuget"}
		row, err := resolveNuGetLibyear(context.Background(), dep)
		restore()
		srv.Close()
		if err == nil || row != nil {
			t.Fatalf("HTTP %d for a listed page: row %+v, err %v; want an error and no row", status, row, err)
		}
		if registryAnsweredNotFound(err) || isDefinitiveRegistryMiss(err) || isCacheableRegistryAnswer(err) {
			t.Errorf("HTTP %d for a listed page is typed as an answer about the package: %v", status, err)
		}
		if got := libyearStatus(dep, nil, err); got != model.LibyearLookupFailed {
			t.Errorf("HTTP %d for a listed page: status %q, want lookup_failed", status, got)
		}
		if got := libyearMissLineOf(libyearStatus(dep, nil, err), err); got != libyearMissFailed {
			t.Errorf("HTTP %d for a listed page is counted on line %d, want the failures WARN", status, got)
		}
		if !strings.Contains(err.Error(), "/page1.json") || !strings.Contains(err.Error(), "HTTP") {
			t.Errorf("the error does not name the page asked and its answer: %v", err)
		}
	}
}

// A page that fails for another reason is the lookup's failure, as before.
// The page's address comes from the registry's own answer; if it carries
// credentials, they are not put into the error.
func TestNuGetAListedPageThatFailsNamesThePageWithoutItsUserinfo(t *testing.T) {
	t.Cleanup(resetRegistryBreakers)
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/index.json") {
			host := strings.TrimPrefix(srv.URL, "http://")
			_, _ = io.WriteString(w, `{"items":[{"@id":"http://feed-user:s3cret-token@`+host+`/page1.json"}]}`)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	defer swapBase(&nugetRegistryBase, srv.URL)()
	dep := model.LibyearDep{Name: "Some.Package", Version: "1.0.0", Manager: "nuget"}
	_, err := resolveNuGetLibyear(context.Background(), dep)
	if err == nil || isCacheableRegistryAnswer(err) {
		t.Fatalf("err %v; want a failure without an answer", err)
	}
	if strings.Contains(err.Error(), "s3cret-token") || strings.Contains(err.Error(), "feed-user") {
		t.Errorf("the error holds the page address's userinfo: %v", err)
	}
	if !strings.Contains(err.Error(), "/page1.json") || !strings.Contains(err.Error(), "HTTP 500") {
		t.Errorf("the error does not name the page asked and its answer: %v", err)
	}
}

// A stop while a page is fetched is still a stop.
func TestNuGetAListedPageThatFailsKeepsItsCause(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/index.json") {
			_, _ = io.WriteString(w, `{"items":[{"@id":"`+srv.URL+`/page1.json"}]}`)
			return
		}
		cancel() // the stop arrives while the page is fetched
		<-r.Context().Done()
	}))
	defer srv.Close()
	defer swapBase(&nugetRegistryBase, srv.URL)()
	_, err := resolveNuGetLibyear(ctx, model.LibyearDep{Name: "Some.Package", Version: "1.0.0", Manager: "nuget"})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("err %v; a stop during a page fetch must stay a cancellation", err)
	}
}
