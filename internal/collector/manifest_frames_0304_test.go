// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package collector

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The frames the child writes for a request that does NOT ask for the
// declared package names, held to the frames 0.30.4 wrote (0.30.5, review
// round 2). The request's own bytes are held by
// TestARequestWithoutOwnNamesIsThe0304Request; until this test the other
// half of "with the key off the child is asked, and answers, as in 0.30.4"
// rested on a comparison made outside the tree: a field added to a pass's
// piece (the reading's result travels in one) that every piece then carried
// changed no test.
//
// testdata/manifest_frames_0304.txt was written by running
// manifestFramesText below, with this same fixture, in a checkout of 0.30.4
// (merge 50a0339b). It is not regenerated from this tree: a difference is a
// changed frame, to be explained, never recorded over.

// manifestFramesFixture is a clone of some of everything a pass reads:
// manifests that parse and that do not, a Maven build read whole and one
// that is not, deep and skipped directories, three lockfiles.
var manifestFramesFixture = map[string]string{
	"package.json":     `{"name":"@scope/root","dependencies":{"left-pad":"^1.3.0"}}`,
	"yarn.lock":        "left-pad@^1.3.0:\n  version \"1.3.0\"\n",
	"requirements.txt": "requests==2.31.0\n",
	"build.gradle":     "group = 'org.example'\n",
	"web/package.json": `{"name":"web","dependencies":{"react":"18.0.0"}}`,
	"web/Cargo.toml":   "[package]\nname = \"web-core\"\nversion = \"0.1.0\"\n",
	"bad/package.json": "{this is not JSON",
	"bad/Pipfile.lock": "{not json",
	"svc/pom.xml": `<project><groupId>t</groupId><artifactId>svc</artifactId><version>1</version><packaging>pom</packaging>
<modules><module>api</module><module>impl</module></modules><dependencyManagement><dependencies><dependency><groupId>org.x</groupId><artifactId>used</artifactId><version>1</version></dependency><dependency><groupId>org.x</groupId><artifactId>unused</artifactId><version>2</version></dependency></dependencies></dependencyManagement></project>`,
	"svc/api/pom.xml":             `<project><parent><groupId>t</groupId><artifactId>svc</artifactId><version>1</version></parent><artifactId>svc-api</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>used</artifactId></dependency></dependencies></project>`,
	"svc/impl/pom.xml":            `<project><parent><groupId>t</groupId><artifactId>svc</artifactId><version>1</version></parent><artifactId>svc-impl</artifactId></project>`,
	"half/pom.xml":                `<project><groupId>h</groupId><artifactId>half</artifactId><version>1</version><packaging>pom</packaging><modules><module>gone</module><module>there</module></modules><dependencyManagement><dependencies><dependency><groupId>org.y</groupId><artifactId>m</artifactId><version>3</version></dependency></dependencies></dependencyManagement></project>`,
	"half/there/pom.xml":          `<project><parent><groupId>h</groupId><artifactId>half</artifactId><version>1</version></parent><artifactId>half-there</artifactId><dependencies><dependency><groupId>org.x</groupId><artifactId>lib</artifactId><version>1</version></dependency></dependencies></project>`,
	"docs/examples/one/pom.xml":   `<project><groupId>d</groupId><artifactId>example</artifactId><version>1</version></project>`,
	"a/b/c/Cargo.toml":            "[package]\nname = \"deep-crate\"\n[dependencies]\nserde = \"1\"\n",
	"a/b/mix.exs":                 "defmodule Deep.MixProject do\nend\n",
	"a/b/setup.py":                "setup(name=NAME)\n",
	"recipes/x/y/meta.yaml":       "package:\n  name: {{ name }}\n",
	"vendor/dep/package.json":     `{"name":"vendored"}`,
	"node_modules/m/package.json": `{"name":"installed"}`,
	"go.mod":                      "module example.org/m\n\ngo 1.22\n\nrequire example.org/dep v1.2.3\n",
	"sub/pnpm-lock.yaml":          "packages:\n  /a@1.0.0: {}\n",
}

// manifestFramesDir stands for the clone's path in the text, and
// manifestFramesDirToken for it while the text is being made: the path is
// replaced in each string of a frame BEFORE the frame is written as JSON,
// which writes '&', '<' and '>' as escapes (a temporary directory may hold
// any of them, and the path would then not be found in the written text;
// review round 3), and the token, which JSON writes as it stands, becomes
// the recorded spelling afterwards.
const (
	manifestFramesDir      = "<DIR>"
	manifestFramesDirToken = "@@the-clone@@"
)

// manifestFramesWithoutDir replaces the clone's path in every string of a
// decoded frame.
func manifestFramesWithoutDir(v any, dir string) any {
	switch x := v.(type) {
	case string:
		return strings.ReplaceAll(x, dir, manifestFramesDirToken)
	case []any:
		for i := range x {
			x[i] = manifestFramesWithoutDir(x[i], dir)
		}
	case map[string]any:
		for k := range x {
			x[k] = manifestFramesWithoutDir(x[k], dir)
		}
	}
	return v
}

// manifestFramesText is every frame the child writes for the three passes
// over the fixture, one to a line. A frame is read as the JSON it is, not
// through this tree's types, so a field this tree adds to a frame is in the
// text whatever its type says of it. What cannot be equal between two runs
// is taken out, and nothing else: the clone's path, the three cost figures
// of a done frame, and the order of a piece's names and declarations, which
// is the order of a map. (The order of a frame's fields is not held either:
// they are written in the order of their names. A reader of JSON does not
// see it.)
//
// The child runs inside this process, under the limits of a child that
// shares its process (runChildInProcess). 0.30.4's text was recorded under a
// minute of CPU and a gibibyte, in a process that had used neither: the
// limits are in no frame, so the text is the same.
func manifestFramesText(t *testing.T) string {
	t.Helper()
	dir := writeClone(t, manifestFramesFixture)
	out := runChildInProcess(t, manifestRequest{Passes: manifestPassesAll, Dir: dir, RepoID: 9, DevBuildDeps: true, GitHubActionsDeps: true, RemotePomLimit: 5})
	var text strings.Builder
	for n := 1; ; n++ {
		body, err := readManifestFrameBytes(out)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("frame %d: %v", n, err)
		}
		var frame map[string]any
		dec := json.NewDecoder(bytes.NewReader(body))
		dec.UseNumber()
		if err := dec.Decode(&frame); err != nil {
			t.Fatalf("frame %d is not a JSON object: %v", n, err)
		}
		if done, isDone := frame["done"].(map[string]any); isDone {
			for _, cost := range []string{"cpu_nanos", "heap_peak_bytes", "max_rss_bytes"} {
				if _, has := done[cost]; !has {
					t.Fatalf("frame %d: a done frame without %s", n, cost)
				}
				done[cost] = 0
			}
		}
		if part, isPart := frame["part"].(map[string]any); isPart {
			for _, list := range []string{"names", "deps", "unused"} {
				items, _ := part[list].([]any)
				sort.SliceStable(items, func(i, j int) bool {
					a, _ := json.Marshal(items[i])
					b, _ := json.Marshal(items[j])
					return string(a) < string(b)
				})
			}
		}
		line, err := json.Marshal(manifestFramesWithoutDir(frame, dir))
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&text, "FRAME %d %s\n", n, strings.ReplaceAll(string(line), manifestFramesDirToken, manifestFramesDir))
	}
	return text.String()
}

func TestTheChildsFramesWithoutTheNamesAreThe0304Frames(t *testing.T) {
	recorded, err := os.ReadFile(filepath.Join("testdata", "manifest_frames_0304.txt"))
	if err != nil {
		t.Fatal(err)
	}
	got := manifestFramesText(t)
	if got == string(recorded) {
		return
	}
	gotLines, wantLines := strings.Split(got, "\n"), strings.Split(string(recorded), "\n")
	for i := 0; i < len(gotLines) || i < len(wantLines); i++ {
		var g, w string
		if i < len(gotLines) {
			g = gotLines[i]
		}
		if i < len(wantLines) {
			w = wantLines[i]
		}
		if g != w {
			t.Errorf("with no declared names asked for, the child's frames are not the frames of 0.30.4; the first that differs:\n  now: %s\n0.30.4: %s", g, w)
			return
		}
	}
}
