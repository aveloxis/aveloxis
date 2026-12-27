// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package distribution

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The names a scan hands on for the poms of a Maven build, read from the
// rows the scanner returns: these are what the store writes to
// repo_distribution_manifest.package_name_declared, and what the
// vulnerability scan then takes for the repository's own packages.

// pomScanFile is one file of the fake forge: its text, or the way the
// Contents API answers for a file it gives no text for.
type pomScanFile struct {
	content string
	// tooLarge: a file over one megabyte. The Contents API answers it with
	// the encoding "none" and an empty content.
	tooLarge bool
	// gone: the listing names the file, and the request for its content is
	// answered 404.
	gone bool
	// rejected: the request for the file's content is answered 422. That
	// is an answer for this one file, and the scan goes on.
	rejected bool
	// notBase64: the content is sent as text that is not base64. That is
	// no answer about the file, and the scan fails.
	notBase64 bool
}

// pomScanBase64 is a text as the Contents API sends it: base64 in lines of
// sixty characters, each ended by a line feed.
func pomScanBase64(text string) string {
	encoded := base64.StdEncoding.EncodeToString([]byte(text))
	var b strings.Builder
	for len(encoded) > 60 {
		b.WriteString(encoded[:60] + "\n")
		encoded = encoded[60:]
	}
	b.WriteString(encoded + "\n")
	return b.String()
}

// pomScan scans a repository of the fake forge that holds the files given,
// by path: files at the root and one directory down, which is as far as the
// scan walks. It returns what the scan returned and the lines it logged.
func pomScan(t *testing.T, files map[string]pomScanFile) (manifests []model.DistributionManifest, complete bool, logged []map[string]any, err error) {
	t.Helper()
	empty := func(body string) *httptest.Server {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, body)
		}))
		t.Cleanup(s.Close)
		return s
	}
	depsServer, ecoServer := empty(`{"versions":[]}`), empty(`[]`)

	type entry struct {
		Type string `json:"type"`
		Name string `json:"name"`
		Path string `json:"path"`
	}
	// listings are the directories of the repository: "" is its root.
	listings := map[string][]entry{"": {}}
	paths := make([]string, 0, len(files))
	for path := range files {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	for _, path := range paths {
		dir, name, nested := strings.Cut(path, "/")
		if !nested {
			listings[""] = append(listings[""], entry{"file", path, path})
			continue
		}
		if strings.Contains(name, "/") {
			t.Fatalf("%s: the fake forge holds files at the root and one directory down", path)
		}
		if _, listed := listings[dir]; !listed {
			listings[""] = append(listings[""], entry{"dir", dir, dir})
		}
		listings[dir] = append(listings[dir], entry{"file", name, path})
	}
	ghServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		path, contents := strings.CutPrefix(r.URL.Path, "/repos/x/y/contents")
		path = strings.TrimPrefix(path, "/")
		if !contents {
			_, _ = io.WriteString(w, `[]`) // releases, packages: nothing
			return
		}
		if listing, isDir := listings[path]; isDir {
			_ = json.NewEncoder(w).Encode(listing)
			return
		}
		file, has := files[path]
		switch {
		case !has || file.gone:
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, `{"message":"Not Found","status":"404"}`)
		case file.rejected:
			w.WriteHeader(http.StatusUnprocessableEntity)
			_, _ = io.WriteString(w, `{"message":"Unprocessable Entity","status":"422"}`)
		case file.tooLarge:
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "file", "path": path, "size": 1<<20 + 1, "encoding": "none", "content": ""})
		case file.notBase64:
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "file", "path": path, "size": len(file.content), "encoding": "base64", "content": "<project>"})
		default:
			_ = json.NewEncoder(w).Encode(map[string]any{"type": "file", "path": path, "size": len(file.content), "encoding": "base64", "content": pomScanBase64(file.content)})
		}
	}))
	t.Cleanup(ghServer.Close)

	scanner := buildTestScanner(t, depsServer.URL, ecoServer.URL, ghServer.URL, true)
	var log bytes.Buffer
	scanner.Logger = slog.New(slog.NewJSONHandler(&log, &slog.HandlerOptions{Level: slog.LevelDebug}))
	_, manifests, complete, err = scanner.Scan(context.Background(), 7, "x", "y", "https://github.com/x/y")
	for _, line := range strings.Split(strings.TrimSpace(log.String()), "\n") {
		if line == "" {
			continue
		}
		var record map[string]any
		if jsonErr := json.Unmarshal([]byte(line), &record); jsonErr != nil {
			t.Fatalf("log line %q: %v", line, jsonErr)
		}
		logged = append(logged, record)
	}
	return manifests, complete, logged, err
}

// pomScanNames are the declared names of the manifest rows, by path.
func pomScanNames(manifests []model.DistributionManifest) map[string]string {
	names := map[string]string{}
	for _, m := range manifests {
		names[m.ManifestPath] = m.PackageNameDeclared
	}
	return names
}

// pomScanUnnamedMessage is the one line a scan logs for the poms it left
// without a declared name.
const pomScanUnnamedMessage = "distribution: pom.xml files left without a declared name"

// pomScanUnnamedLines are the lines of that message among what was logged.
func pomScanUnnamedLines(logged []map[string]any) []map[string]any {
	var lines []map[string]any
	for _, record := range logged {
		if record["msg"] == pomScanUnnamedMessage {
			lines = append(lines, record)
		}
	}
	return lines
}

const (
	pomScanRoot = `<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>org.example.shop</groupId>
  <artifactId>shop-parent</artifactId>
  <version>1.0</version>
  <packaging>pom</packaging>
  <modules><module>service</module><module>tools</module></modules>
</project>`
	pomScanService = `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.shop</groupId>
    <artifactId>shop-parent</artifactId>
    <version>1.0</version>
  </parent>
  <artifactId>shop-service</artifactId>
  <dependencies>
    <dependency>
      <groupId>org.slf4j</groupId>
      <artifactId>slf4j-api</artifactId>
      <version>2.0.13</version>
    </dependency>
  </dependencies>
</project>`
	pomScanTools = `<project>
  <modelVersion>4.0.0</modelVersion>
  <parent>
    <groupId>org.example.shop</groupId>
    <artifactId>shop-parent</artifactId>
    <version>1.0</version>
  </parent>
  <groupId>org.example.shop</groupId>
  <artifactId>shop-${flavour}</artifactId>
</project>`
)

// The build is a root pom and two modules one directory down. The shapes
// are those of the reader's keycloak and property cases, which Maven was
// asked about (internal/manifest, PomOwnName): a module that writes no
// group has its parent's, and an artifactId written with a property is not
// decided from one file. Each pom is longer than sixty base64 characters,
// so its content arrives in several lines, as the forge sends it.
func TestScanNamesAMavenModuleByItsOwnCoordinates(t *testing.T) {
	manifests, complete, _, err := pomScan(t, map[string]pomScanFile{
		"pom.xml":         {content: pomScanRoot},
		"service/pom.xml": {content: pomScanService},
		"tools/pom.xml":   {content: pomScanTools},
	})
	if err != nil || !complete {
		t.Fatalf("scan: err=%v complete=%v, want a complete scan", err, complete)
	}
	want := map[string]string{
		"pom.xml":         "org.example.shop:shop-parent",
		"service/pom.xml": "org.example.shop:shop-service",
		// Not decided: the row is kept, with no name.
		"tools/pom.xml": "",
	}
	for _, m := range manifests {
		if m.ManifestType != "maven" {
			t.Errorf("%s: manifest type %q, want maven", m.ManifestPath, m.ManifestType)
		}
	}
	got := pomScanNames(manifests)
	if len(manifests) != len(want) {
		t.Errorf("%d manifest rows (%v), want %d: a pom with no name keeps its row", len(manifests), got, len(want))
	}
	for path, name := range want {
		declared, row := got[path]
		if !row {
			t.Errorf("%s: no manifest row", path)
			continue
		}
		if declared != name {
			t.Errorf("%s: declared name %q, want %q", path, declared, name)
		}
	}
	if got["service/pom.xml"] == "org.slf4j:shop-service" {
		t.Error("service/pom.xml is named with the group of its first dependency: a package that does not exist")
	}
}

// A pom the scan cannot name keeps its manifest row, with an empty name,
// whatever the reason: the forge sends no content for a file over one
// megabyte, the request for the content of one file is answered 404 or
// rejected, the file is not one well-formed project, or it writes its
// artifactId twice. The scan is complete: none of these is a failure of
// the scan.
//
// The scan logs ONE line for them, with a count for each reason, and counts
// pom.xml files only: a package.json with no name is not among them.
func TestScanKeepsAndCountsThePomsItCannotName(t *testing.T) {
	manifests, complete, logged, err := pomScan(t, map[string]pomScanFile{
		"pom.xml":           {content: pomScanRoot},
		"service/pom.xml":   {content: pomScanService},
		"tools/pom.xml":     {content: pomScanTools},
		"large/pom.xml":     {tooLarge: true},
		"gone/pom.xml":      {gone: true},
		"odd/pom.xml":       {rejected: true},
		"cut/pom.xml":       {content: `<project><groupId>org.example.shop</groupId><artifactId>cut</artifactId><dependencies><dependency>`},
		"twice/pom.xml":     {content: `<project><groupId>org.example.shop</groupId><artifactId>one</artifactId><artifactId>two</artifactId></project>`},
		"settings/pom.xml":  {content: `<settings><groupId>org.example.shop</groupId><artifactId>settings</artifactId></settings>`},
		"web/package.json":  {content: `{"private": true}`},
		"docs/package.json": {gone: true},
	})
	if err != nil || !complete {
		t.Fatalf("scan: err=%v complete=%v, want a complete scan", err, complete)
	}
	want := map[string]string{
		"pom.xml":           "org.example.shop:shop-parent",
		"service/pom.xml":   "org.example.shop:shop-service",
		"tools/pom.xml":     "",
		"large/pom.xml":     "",
		"gone/pom.xml":      "",
		"odd/pom.xml":       "",
		"cut/pom.xml":       "",
		"twice/pom.xml":     "",
		"settings/pom.xml":  "",
		"web/package.json":  "",
		"docs/package.json": "",
	}
	got := pomScanNames(manifests)
	if len(manifests) != len(want) {
		t.Errorf("%d manifest rows (%v), want %d: a manifest with no name keeps its row", len(manifests), got, len(want))
	}
	for path, name := range want {
		if declared, row := got[path]; !row || declared != name {
			t.Errorf("%s: row %v with the declared name %q, want a row with %q", path, row, declared, name)
		}
	}

	lines := pomScanUnnamedLines(logged)
	if len(lines) != 1 {
		t.Fatalf("%d lines %q, want one for the scan: %v", len(lines), pomScanUnnamedMessage, logged)
	}
	line := lines[0]
	if line["level"] != "INFO" {
		t.Errorf("the line is logged at %v, want INFO", line["level"])
	}
	wantCounts := map[string]float64{
		"repo_id": 7,
		// Nine pom.xml files, seven of them without a name.
		"poms":                  9,
		"unnamed":               7,
		"property":              1,
		"no_content":            3,
		"not_well_formed":       1,
		"element_written_twice": 1,
		"not_a_project_pom":     1,
	}
	for key, n := range wantCounts {
		if line[key] != n {
			t.Errorf("the line has %s=%v, want %v (line: %v)", key, line[key], n, line)
		}
	}
	if line["owner"] != "x" || line["repo"] != "y" {
		t.Errorf("the line names %v/%v, want x/y", line["owner"], line["repo"])
	}
	// A reason that did not occur is not on the line.
	for _, absent := range []string{"not_decodable", "no_coordinates", "not_a_package_name"} {
		if _, has := line[absent]; has {
			t.Errorf("the line has %s=%v for a reason that did not occur", absent, line[absent])
		}
	}
}

// A scan that names every pom logs no such line, and neither does a scan of
// a repository with no pom.
func TestScanLogsNoPomLineWhenEveryPomIsNamed(t *testing.T) {
	for what, files := range map[string]map[string]pomScanFile{
		"every pom named": {"pom.xml": {content: pomScanRoot}, "service/pom.xml": {content: pomScanService}},
		"no pom":          {"package.json": {content: `{"private": true}`}, "docs/package.json": {gone: true}},
	} {
		_, complete, logged, err := pomScan(t, files)
		if err != nil || !complete {
			t.Fatalf("%s: scan: err=%v complete=%v, want a complete scan", what, err, complete)
		}
		if lines := pomScanUnnamedLines(logged); len(lines) != 0 {
			t.Errorf("%s: the scan logged %v", what, lines)
		}
	}
}

// A scan that fails stores nothing, and logs no count of names it did not
// hand on. Content that is not base64 is no answer about the file.
func TestAFailedScanLogsNoPomLine(t *testing.T) {
	manifests, _, logged, err := pomScan(t, map[string]pomScanFile{
		"pom.xml":       {content: pomScanRoot},
		"tools/pom.xml": {content: pomScanTools},
		"zz/pom.xml":    {content: pomScanService, notBase64: true},
	})
	if err == nil || manifests != nil {
		t.Fatalf("scan: err=%v with %d rows, want a failed scan and no rows", err, len(manifests))
	}
	if lines := pomScanUnnamedLines(logged); len(lines) != 0 {
		t.Errorf("the failed scan logged %v", lines)
	}
}
