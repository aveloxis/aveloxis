// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

// 0.30.4 (summary/43 §20 item 6). Twenty hours of production log after the
// 0.30.3 deploy held 1,307 `libyear resolution failures for ecosystem`
// WARNs; 14,903 of the dependencies in them were Maven, every sample a 404
// from both configured repositories, and the largest cases were a build's
// own modules. Two changes, each pinned here:
//
//   - A. The WARN says only what is a failure. A dependency every registry
//     asked answered "not found" for (errRegistryNotFound) is an answer: it
//     is counted per repository and manager and logged once at INFO. Every
//     other error (a 403, a 5xx, a timeout, a coordinate that cannot be
//     asked, a distrusted repository, a forge's own answer) keeps the WARN
//     exactly as before (v0.27.19: silence hid two ecosystem outages).
//   - B. A module of the repository's own Maven build (Maven resolves it from
//     the reactor) is looked up exactly as before, and every answer a registry
//     gives is stored exactly as before. Only when every registry asked
//     answers "not found" is its status built_in_repository instead of
//     not_on_registry, counted on its own INFO line. (A first version skipped
//     the lookup; a published module then lost the latest version and the
//     libyear 0.30.3 stored for it.)
//
// No stored status of any other row changes.

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
	"github.com/aveloxis/aveloxis/internal/platform"
)

// libyearNotOnRegistriesMsg and libyearBuiltInRepositoryMsg are the two INFO
// lines; the WARN keeps its message.
const (
	libyearFailuresMsg          = "libyear resolution failures for ecosystem"
	libyearNotOnRegistriesMsg   = "libyear: dependencies not on the configured registries (every registry asked answered not found)"
	libyearBuiltInRepositoryMsg = "libyear: dependencies built by the repository's own Maven build that the configured registries do not have"
)

// The decision itself: only the registry's "not found" (404, 410, or a
// resolver's wrapped errRegistryNotFound) is an answer for the log. A forge's
// definitive answer (SwiftPM, through the forge client) also gives the row
// not_on_registry, and still WARNs as before: the brief keeps every other
// error unchanged, and a forge's ClassSkip covers more than a 404.
func TestRegistryAnsweredNotFound(t *testing.T) {
	timeout := &url.Error{Op: "Get", URL: "https://registry.example/x", Err: context.DeadlineExceeded}
	for _, c := range []struct {
		name string
		err  error
		want bool
	}{
		{"404", &registryStatusError{url: "u", status: http.StatusNotFound}, true},
		{"410", &registryStatusError{url: "u", status: http.StatusGone}, true},
		{"a resolver's wrapped miss", fmt.Errorf("maven metadata for x lists no versions: %w", errRegistryNotFound), true},
		{"403", &registryStatusError{url: "u", status: http.StatusForbidden}, false},
		{"429", &registryStatusError{url: "u", status: http.StatusTooManyRequests}, false},
		{"500", &registryStatusError{url: "u", status: http.StatusInternalServerError}, false},
		{"503", &registryStatusError{url: "u", status: http.StatusServiceUnavailable}, false},
		{"a timeout", timeout, false},
		{"a coordinate that cannot be asked", fmt.Errorf("invalid maven coordinate: x: %w", errRegistryCannotBeAsked), false},
		{"every repository distrusted", errRepositoryDistrusted, false},
		{"a forge's definitive answer", fmt.Errorf("release lookup: %w", platform.ErrNotFound), false},
		{"no error", nil, false},
	} {
		if got := registryAnsweredNotFound(c.err); got != c.want {
			t.Errorf("%s: registryAnsweredNotFound = %v, want %v", c.name, got, c.want)
		}
	}
}

// The status of a module of the build, from the one function that decides a
// status: built_in_repository replaces only not_on_registry from a registry's
// "not found"; every other answer, and every failure, is what it was in
// 0.30.3.
func TestLibyearStatusOfAModuleOfTheBuild(t *testing.T) {
	module := model.LibyearDep{Name: "org.example:a", Version: "1.0-SNAPSHOT", Manager: "maven", ReactorVersion: "1.0-SNAPSHOT"}
	notFound := &registryStatusError{url: "u", status: http.StatusNotFound}
	dated := &model.LibyearRow{CurrentReleaseDate: "2021-01-01T00:00:00Z", LatestReleaseDate: "2024-01-01T00:00:00Z"}
	undated := &model.LibyearRow{LatestReleaseDate: "2024-01-01T00:00:00Z"}
	for _, c := range []struct {
		name string
		dep  model.LibyearDep
		row  *model.LibyearRow
		err  error
		want string
	}{
		{"every registry asked answered not found", module, nil, notFound, model.LibyearBuiltInRepository},
		{"410 is the same answer", module, nil, &registryStatusError{url: "u", status: http.StatusGone}, model.LibyearBuiltInRepository},
		{"a registry has it, with dates", module, dated, nil, model.LibyearResolved},
		{"a registry has it, no date for the version (a SNAPSHOT)", module, undated, nil, model.LibyearNoReleaseDate},
		{"a failure without an answer", module, nil, &registryStatusError{url: "u", status: http.StatusForbidden}, model.LibyearLookupFailed},
		{"a server error", module, nil, &registryStatusError{url: "u", status: http.StatusBadGateway}, model.LibyearLookupFailed},
		{"no row and no error", module, nil, nil, model.LibyearLookupFailed},
		{"a coordinate that cannot be asked", module, nil, fmt.Errorf("x: %w", errRegistryCannotBeAsked), model.LibyearCannotBeAsked},
		{"a forge's definitive answer is not a registry's not found", module, nil, fmt.Errorf("x: %w", platform.ErrNotFound), model.LibyearNotOnRegistry},
		// The mark is the reader's; a version changed since is not the
		// module's, and a "not found" is not_on_registry as for any other.
		{"a version moved after the match", func() model.LibyearDep { d := module; d.Version = "1.1"; return d }(), nil, notFound, model.LibyearNotOnRegistry},
		{"an unmarked dependency", func() model.LibyearDep { d := module; d.ReactorVersion = ""; return d }(), nil, notFound, model.LibyearNotOnRegistry},
	} {
		if got := libyearStatus(c.dep, c.row, c.err); got != c.want {
			t.Errorf("%s: libyearStatus = %q, want %q", c.name, got, c.want)
		}
	}
}

// loggingWholeReplaceFixture is the whole-replace fixture with its analysis
// log kept as JSON records.
func loggingWholeReplaceFixture(t *testing.T, name string, registry http.HandlerFunc) (*wholeReplaceFixture, *lockedBuffer) {
	t.Helper()
	f := newWholeReplaceFixture(t, name, registry)
	logs := &lockedBuffer{}
	f.ac.logger = slog.New(slog.NewJSONHandler(logs, &slog.HandlerOptions{Level: slog.LevelInfo}))
	return f, logs
}

// records are the log's records with the message given.
func records(t *testing.T, logs *lockedBuffer, msg string) []map[string]any {
	t.Helper()
	var out []map[string]any
	sc := bufio.NewScanner(strings.NewReader(logs.String()))
	sc.Buffer(make([]byte, 0, 1<<20), 1<<24)
	for sc.Scan() {
		var r map[string]any
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			t.Fatalf("a log line that is not JSON: %q: %v", sc.Text(), err)
		}
		if r["msg"] == msg {
			out = append(out, r)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// statuses are the stored rows' libyear_status, by name.
func (f *wholeReplaceFixture) statuses(t *testing.T) map[string]string {
	t.Helper()
	rows, err := f.store.Pool().Query(context.Background(),
		`SELECT name, COALESCE(libyear_status, '') FROM aveloxis_data.repo_deps_libyear WHERE repo_id = $1`, f.repoID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var name, status string
		if err := rows.Scan(&name, &status); err != nil {
			t.Fatal(err)
		}
		out[name] = status
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func (f *wholeReplaceFixture) scan(t *testing.T) {
	t.Helper()
	if err := f.ac.scanLibyear(context.Background(), f.repoID, f.dir, f.ac.readClone(context.Background(), f.repoID, f.dir), nil, &AnalysisResult{}); err != nil {
		t.Fatal(err)
	}
}

// A. A run whose only misses are 404s logs no WARN and one INFO per manager,
// with the count. The rows' statuses are what they were.
func TestLibyearNotFoundAnswersAreInfoNotWarn(t *testing.T) {
	m1, m2 := uniq(t, "nf-one"), uniq(t, "nf-two")
	f, logs := loggingWholeReplaceFixture(t, "notfound", func(w http.ResponseWriter, r *http.Request) { http.NotFound(w, r) })
	f.manifest(t, map[string]string{m1: "1.0.0", m2: "2.0.0"})
	f.scan(t)

	if warns := records(t, logs, libyearFailuresMsg); len(warns) != 0 {
		t.Errorf("a run whose registry answered not found for everything WARNed: %v", warns)
	}
	infos := records(t, logs, libyearNotOnRegistriesMsg)
	if len(infos) != 1 {
		t.Fatalf("not-found INFO lines = %d (%v), want 1", len(infos), infos)
	}
	if infos[0]["level"] != "INFO" || infos[0]["manager"] != "npm" || infos[0]["deps"] != float64(2) {
		t.Errorf("INFO record %v; want level INFO, manager npm, deps 2", infos[0])
	}
	if s, _ := infos[0]["sample_error"].(string); !strings.Contains(s, "HTTP 404") {
		t.Errorf("sample_error %q does not name the answer", s)
	}
	if got := f.statuses(t); got[m1] != model.LibyearNotOnRegistry || got[m2] != model.LibyearNotOnRegistry || len(got) != 2 {
		t.Errorf("statuses %v; want both not_on_registry, as before", got)
	}
}

// A. A 403 or a 5xx is a failure that says nothing: it still WARNs, with its
// own count, beside the INFO for the 404 in the same run.
func TestLibyearFailuresStillWarnBesideNotFound(t *testing.T) {
	missing, forbidden, broken := uniq(t, "nf-missing"), uniq(t, "nf-forbidden"), uniq(t, "nf-broken")
	f, logs := loggingWholeReplaceFixture(t, "notfoundmix", func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.Contains(r.URL.Path, forbidden):
			http.Error(w, "forbidden", http.StatusForbidden)
		case strings.Contains(r.URL.Path, broken):
			http.Error(w, "boom", http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	})
	f.manifest(t, map[string]string{missing: "1.0.0", forbidden: "2.0.0", broken: "3.0.0"})
	f.scan(t)

	warns := records(t, logs, libyearFailuresMsg)
	if len(warns) != 1 {
		t.Fatalf("failure WARN lines = %d (%v), want 1", len(warns), warns)
	}
	if warns[0]["level"] != "WARN" || warns[0]["manager"] != "npm" || warns[0]["failed_deps"] != float64(2) {
		t.Errorf("WARN record %v; want level WARN, manager npm, failed_deps 2 (the 403 and the 500)", warns[0])
	}
	infos := records(t, logs, libyearNotOnRegistriesMsg)
	if len(infos) != 1 || infos[0]["deps"] != float64(1) {
		t.Errorf("not-found INFO lines %v; want one, deps 1 (the 404)", infos)
	}
	want := map[string]string{missing: model.LibyearNotOnRegistry, forbidden: model.LibyearLookupFailed, broken: model.LibyearLookupFailed}
	if got := f.statuses(t); len(got) != len(want) || got[missing] != want[missing] || got[forbidden] != want[forbidden] || got[broken] != want[broken] {
		t.Errorf("statuses %v, want %v", got, want)
	}
}

// writeClone writes files into the fixture's clone.
func (f *wholeReplaceFixture) writeClone(t *testing.T, files map[string]string) {
	t.Helper()
	for rel, body := range files {
		p := filepath.Join(f.dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// reactorClone is a two-module reactor of group g at 1.0-SNAPSHOT: module b
// depends on module a at version, and on one artifact of another group, ext.
func reactorClone(g, version, ext string) map[string]string {
	return reactorCloneAt(g, "1.0-SNAPSHOT", version, ext)
}

// reactorCloneAt is reactorClone with the build at the version given.
func reactorCloneAt(g, buildVersion, version, ext string) map[string]string {
	parent := `<parent><groupId>` + g + `</groupId><artifactId>parent</artifactId><version>` + buildVersion + `</version></parent>`
	return map[string]string{
		"pom.xml": `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>
  <groupId>` + g + `</groupId><artifactId>parent</artifactId><version>` + buildVersion + `</version><packaging>pom</packaging>
  <modules><module>a</module><module>b</module></modules></project>`,
		"a/pom.xml": `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>` + parent + `
  <artifactId>a</artifactId></project>`,
		"b/pom.xml": `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion>` + parent + `
  <artifactId>b</artifactId>
  <dependencies>
    <dependency><groupId>` + g + `</groupId><artifactId>a</artifactId><version>` + version + `</version></dependency>
    <dependency><groupId>` + ext + `</groupId><artifactId>lib</artifactId><version>1.0</version></dependency>
  </dependencies></project>`,
	}
}

// requestLog records the registry paths asked.
type requestLog struct {
	mu    sync.Mutex
	paths []string
}

func (l *requestLog) handler(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	l.paths = append(l.paths, r.URL.Path)
	l.mu.Unlock()
	http.NotFound(w, r)
}

func (l *requestLog) asked(part string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, p := range l.paths {
		if strings.Contains(p, part) {
			n++
		}
	}
	return n
}

// B. Module b's dependency on module a at ${project.version}, which no
// registry has: it is asked about as in 0.30.3, every registry answers not
// found, and its row is kept with the purl it always had and the status
// built_in_repository, counted on its own INFO line (not the not-found
// line). The vulnerability scan still asks about it. The other group's
// artifact is not_on_registry as before.
func TestReactorModuleTheRegistriesDoNotHaveIsBuiltInRepository(t *testing.T) {
	g, ext := "org.example."+strings.ReplaceAll(uniq(t, "reactor"), "-", ""), "org.other."+strings.ReplaceAll(uniq(t, "ext"), "-", "")
	asked := &requestLog{}
	f, logs := loggingWholeReplaceFixture(t, "reactor", asked.handler)
	f.writeClone(t, reactorClone(g, "${project.version}", ext))
	f.scan(t)

	aPath, extPath := "/"+strings.ReplaceAll(g, ".", "/")+"/a/", "/"+strings.ReplaceAll(ext, ".", "/")+"/lib/"
	if n := asked.asked(aPath); n == 0 {
		t.Error("the reactor's own module a was not looked up; 0.30.3 looked it up, and a registry may have it")
	}
	if asked.asked(extPath) == 0 {
		t.Fatal("the other group's artifact was not asked about: the fake is not in the path (the fixture moved)")
	}
	var purl, version, status, latest string
	var libyearNull bool
	if err := f.store.Pool().QueryRow(context.Background(), `
		SELECT purl, current_version, COALESCE(libyear_status, ''), COALESCE(latest_version, ''), libyear IS NULL
		FROM aveloxis_data.repo_deps_libyear WHERE repo_id = $1 AND name = $2`, f.repoID, g+":a").Scan(&purl, &version, &status, &latest, &libyearNull); err != nil {
		t.Fatalf("the module's row: %v", err)
	}
	// The purl manifestPurl builds, which is the one the 404 path stored.
	if want := "pkg:maven/" + g + "/a@1.0-SNAPSHOT"; purl != want || version != "1.0-SNAPSHOT" || latest != "" || !libyearNull {
		t.Errorf("row purl %q version %q latest %q libyear null %v; want %q, 1.0-SNAPSHOT, no latest, null", purl, version, latest, libyearNull, want)
	}
	if status != model.LibyearBuiltInRepository {
		t.Errorf("status %q, want %q", status, model.LibyearBuiltInRepository)
	}
	if got := f.statuses(t)[ext+":lib"]; got != model.LibyearNotOnRegistry {
		t.Errorf("the other group's artifact: status %q, want not_on_registry, as before", got)
	}
	built := records(t, logs, libyearBuiltInRepositoryMsg)
	if len(built) != 1 || built[0]["level"] != "INFO" || built[0]["deps"] != float64(1) || built[0]["sample_dep"] != g+":a" {
		t.Errorf("own-module INFO lines %v; want one at INFO, deps 1, sample_dep %s", built, g+":a")
	}
	notFound := records(t, logs, libyearNotOnRegistriesMsg)
	if len(notFound) != 1 || notFound[0]["manager"] != "maven" || notFound[0]["deps"] != float64(1) {
		t.Errorf("not-found INFO lines %v; want one for maven, deps 1 (the other group's artifact, not the module)", notFound)
	}
	if warns := records(t, logs, libyearFailuresMsg); len(warns) != 0 {
		t.Errorf("WARNed: %v", warns)
	}
	// The scan sees the module's row, as it did when the row came from a
	// 404.
	queries := stubOSV(t, nil)
	if _, err := ScanVulnerabilities(context.Background(), f.store, f.repoID, f.ac.logger, nil, true); err != nil {
		t.Fatal(err)
	}
	if *queries != 2 {
		t.Errorf("the scan sent %d targets; want 2 (the module and the other artifact)", *queries)
	}
}

// publishedModuleRegistry answers for module a of group g as a repository
// that has it: versions 1.0 and 1.1, each .pom dated; everything else 404.
func publishedModuleRegistry(g string) http.HandlerFunc {
	base := "/" + strings.ReplaceAll(g, ".", "/") + "/a/"
	dates := map[string]string{
		base + "1.0/a-1.0.pom": "Mon, 04 Jan 2021 00:00:00 GMT",
		base + "1.1/a-1.1.pom": "Mon, 01 Jan 2024 00:00:00 GMT",
	}
	return func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == base+"maven-metadata.xml":
			_, _ = io.WriteString(w, `<metadata><groupId>`+g+`</groupId><artifactId>a</artifactId><versioning>`+
				`<latest>1.1</latest><release>1.1</release><versions><version>1.0</version><version>1.1</version></versions>`+
				`</versioning></metadata>`)
		case dates[r.URL.Path] != "":
			w.Header().Set("Last-Modified", dates[r.URL.Path])
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, r)
		}
	}
}

// B. A module of the build that a registry HAS: every answer is stored as
// 0.30.3 stored it. A released version resolves (latest 1.1, a libyear); a
// SNAPSHOT of it has no release date and keeps the latest version.
func TestReactorModuleARegistryHasIsStoredAsBefore(t *testing.T) {
	for _, c := range []struct {
		name, buildVersion, status, latest string
		libyear                            bool
	}{
		{"a released version", "1.0", model.LibyearResolved, "1.1", true},
		{"a SNAPSHOT version", "1.0-SNAPSHOT", model.LibyearNoReleaseDate, "1.1", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			g := "org.example." + strings.ReplaceAll(uniq(t, "published"), "-", "")
			f, logs := loggingWholeReplaceFixture(t, "published", publishedModuleRegistry(g))
			f.writeClone(t, reactorCloneAt(g, c.buildVersion, "${project.version}", "org.other."+strings.ReplaceAll(uniq(t, "extp"), "-", "")))
			f.scan(t)
			var status, latest string
			var libyear *float64
			if err := f.store.Pool().QueryRow(context.Background(), `
				SELECT COALESCE(libyear_status, ''), COALESCE(latest_version, ''), libyear
				FROM aveloxis_data.repo_deps_libyear WHERE repo_id = $1 AND name = $2`, f.repoID, g+":a").Scan(&status, &latest, &libyear); err != nil {
				t.Fatalf("the module's row: %v", err)
			}
			if status != c.status || latest != c.latest || (libyear != nil) != c.libyear {
				t.Errorf("status %q latest %q libyear %v; want %q, %q, libyear set %v (0.30.3's answer)", status, latest, libyear, c.status, c.latest, c.libyear)
			}
			if built := records(t, logs, libyearBuiltInRepositoryMsg); len(built) != 0 {
				t.Errorf("a module a registry has was counted as one the registries do not have: %v", built)
			}
		})
	}
}

// B. The same reactor where b asks for another version of a: Maven asks the
// repositories, and so does the analysis.
func TestReactorModuleAtAnotherVersionIsLookedUpByTheAnalysis(t *testing.T) {
	g, ext := "org.example."+strings.ReplaceAll(uniq(t, "reactorv"), "-", ""), "org.other."+strings.ReplaceAll(uniq(t, "extv"), "-", "")
	asked := &requestLog{}
	f, logs := loggingWholeReplaceFixture(t, "reactorv", asked.handler)
	f.writeClone(t, reactorClone(g, "0.9", ext))
	f.scan(t)

	if asked.asked("/"+strings.ReplaceAll(g, ".", "/")+"/a/") == 0 {
		t.Error("a:0.9 is not the reactor's a:1.0-SNAPSHOT and was not looked up")
	}
	if got := f.statuses(t)[g+":a"]; got != model.LibyearNotOnRegistry {
		t.Errorf("status %q, want not_on_registry (the registry's answer)", got)
	}
	if built := records(t, logs, libyearBuiltInRepositoryMsg); len(built) != 0 {
		t.Errorf("built-in INFO for a dependency on another version: %v", built)
	}
}

// C3 of the 0.30.4 review: a Maven repository's 200 whose body parses as XML
// and holds no versions was typed "not found" whatever it was. A sign-in page
// (XHTML) or an XML error body is no answer about the artifact: it is a
// failure without an answer (lookup_failed, the WARN), as Packagist's and
// Hex's unexpected shapes are (0.29.156, SR-5). Only a metadata document that
// lists no versions is the repository saying it has none.
//
// Copilot's review of PR #273 (r5003071391): the root was checked only when
// no version was read, so a body that is not metadata but carries
// <versioning> elements was read as metadata and its version stored. The
// root is checked first: such a body is no answer, versions or not.
func TestMavenMetadataThatIsNotMetadataIsNoAnswer(t *testing.T) {
	// Each error names the metadata URL asked (with several repositories
	// configured, the WARN's sample_error must say which host answered) and,
	// for a body that is not metadata, its root element.
	for _, c := range []struct {
		name, body, root string
		notFound         bool
	}{
		{"an XHTML sign-in page", `<html xmlns="http://www.w3.org/1999/xhtml"><head><title>Sign in</title></head>` +
			`<body><form action="/login"><input name="user"/></form></body></html>`, "html", false},
		{"an XML error body", `<?xml version="1.0" encoding="UTF-8"?><error><code>AccessDenied</code><message>Access Denied</message></error>`, "error", false},
		{"an XML error body that carries versioning", `<error><versioning><release>9.9</release><latest>9.9</latest>` +
			`<versions><version>9.9</version></versions></versioning></error>`, "error", false},
		{"an XHTML page that carries a latest version", `<html xmlns="http://www.w3.org/1999/xhtml"><versioning><latest>2.0</latest></versioning></html>`, "html", false},
		{"metadata that lists no versions", `<metadata><groupId>org.example</groupId><artifactId>a</artifactId></metadata>`, "", true},
		{"namespaced metadata that lists no versions", `<metadata xmlns="http://maven.apache.org/METADATA/1.1.0" modelVersion="1.1.0">` +
			`<groupId>org.example</groupId><artifactId>a</artifactId><versioning></versioning></metadata>`, "", true},
		{"a root element of hostile length", `<` + strings.Repeat("x", 1<<16) + `/>`, strings.Repeat("x", mavenRootNameLogBytes), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, c.body) }))
			defer srv.Close()
			defer swapBase(&mavenRepositoryBase, srv.URL)()
			dep := model.LibyearDep{Name: "org.example:a", Version: "1.0", Manager: "maven"}
			row, err := resolveMavenLibyear(context.Background(), dep)
			if err == nil {
				t.Fatalf("a body that is no answer gave a row: %+v", row)
			}
			if got := registryAnsweredNotFound(err); got != c.notFound {
				t.Errorf("registryAnsweredNotFound = %v, want %v (error %v)", got, c.notFound, err)
			}
			if !strings.Contains(err.Error(), srv.URL+"/org/example/a/maven-metadata.xml") {
				t.Errorf("the error does not name the metadata URL asked: %v", err)
			}
			if c.root != "" && !strings.Contains(err.Error(), `"`+c.root) {
				t.Errorf("the error does not name the root element %.40q: %.200v", c.root, err)
			}
			if len(err.Error()) > len(srv.URL)+2*mavenRootNameLogBytes+256 {
				t.Errorf("the error is %d bytes: a hostile root element reached it whole", len(err.Error()))
			}
			want := model.LibyearLookupFailed
			if c.notFound {
				want = model.LibyearNotOnRegistry
			}
			if got := libyearStatus(dep, nil, err); got != want {
				t.Errorf("status %q, want %q", got, want)
			}
		})
	}
}

// The manifest child sizes the pieces it sends by every string a dependency
// carries; ReactorVersion is one of them (C6 of the 0.30.4 review).
func TestLibyearDepBytesCountsTheReactorVersion(t *testing.T) {
	d := model.LibyearDep{Name: "org.example:a", Version: "1.0-SNAPSHOT", Manager: "maven"}
	marked := d
	marked.ReactorVersion = "1.0-SNAPSHOT"
	if got := libyearDepBytes(marked) - libyearDepBytes(d); got != len(marked.ReactorVersion) {
		t.Errorf("ReactorVersion adds %d bytes to the count, want %d", got, len(marked.ReactorVersion))
	}
}
