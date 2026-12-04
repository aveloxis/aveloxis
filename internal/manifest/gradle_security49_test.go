// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

// Review 49's link-resolution probes (par/review-49/zz49_sec_test.go),
// kept: each tree is read with and without content outside the clone, and
// the answers must not differ (nothing outside is read, listed or decides
// an answer). Two kinds of
// evidence: a row carrying 6.6.6 (or outside:leak) was READ from outside;
// a difference in the answer between two trees that differ ONLY outside the
// clone proves something outside was LISTED or PROBED.

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

type gSec49Case struct {
	name  string
	files map[string]string // in the clone
	out   map[string]string // outside (base/outside/...)
	links map[string]string // clone path -> target; "@out" prefix = absolute outside path
	read  []string
	// existenceBit: the answers may differ by whether something exists
	// outside the clone, and by nothing else. Only X6 is so: it asks
	// Walk.Read for a manifest path that goes through a link out of the
	// clone, and Walk.Read's own readability check (not the Gradle
	// reader, which looks at nothing outside: review 50, F2) opens that
	// path. The collector's walk never asks for such a path
	// (collector/manifest_pass.go, review 49 X6).
	existenceBit bool
}

func gSec49Run(t *testing.T, c gSec49Case, outFiles map[string]string) string {
	base := t.TempDir()
	if r, err := filepath.EvalSymlinks(base); err == nil {
		base = r
	}
	root := filepath.Join(base, "clone")
	outside := filepath.Join(base, "outside")
	w := func(p, s string) {
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		if strings.HasSuffix(p, "/") {
			_ = os.MkdirAll(p, 0o755)
			return
		}
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	_ = os.MkdirAll(root, 0o755)
	_ = os.MkdirAll(filepath.Join(outside, "sub"), 0o755)
	for p, s := range c.files {
		w(filepath.Join(root, p), s)
	}
	for p, s := range outFiles {
		w(filepath.Join(outside, p), s)
	}
	for l, target := range c.links {
		p := filepath.Join(root, filepath.FromSlash(l))
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		target = strings.ReplaceAll(target, "@out", outside)
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
	}
	var lines []string
	wk := NewWalk(root, nil)
	reads := c.read
	if len(reads) == 0 {
		reads = []string{"build.gradle"}
	}
	for _, r := range reads {
		res := wk.Read(filepath.Join(root, r), Options{})
		for _, d := range res.Deps {
			lines = append(lines, fmt.Sprintf("%s %s@%q src=%q reason=%q", r, d.Name, d.Version, d.VersionSource, d.VersionReason))
		}
		if res.Failure != nil {
			lines = append(lines, r+" err="+res.Failure.Error())
		}
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n")
}

func TestNothingOutsideTheCloneDecidesAGradleAnswer(t *testing.T) {
	java := "apply plugin: 'java'\n"
	dep := "dependencies { implementation \"g:m:$v\" }\n"
	cases := []gSec49Case{
		// X1: a file through a link whose target has .. after a link out.
		{name: "X1 apply from: a -> l/../x.gradle, l -> outside/sub",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "ext.v = '1.0'\napply from: 'a'\n" + dep, "x.gradle": "ext.v = '1.1'\n"},
			out:   map[string]string{"x.gradle": "ext.v = '6.6.6'\n"},
			links: map[string]string{"l": "@out/sub", "a": "l/../x.gradle"}},
		// X2: the root's gradle directory through such a link: listed?
		{name: "X2 gradle -> l/../cat (catalogues listed)",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "dependencies {\n implementation a.mm\n implementation b.nn\n}\n",
				"cat/a.versions.toml": "[libraries]\nmm = \"g:mm:1.0\"\n", "cat/b.versions.toml": "[libraries]\nnn = \"g:nn:1.0\"\n"},
			out:   map[string]string{"cat/a.versions.toml": "x"},
			links: map[string]string{"l": "@out/sub", "gradle": "l/../cat"}},
		// X3: an included build through such a link: listed?
		{name: "X3 includeBuild('inc'), inc -> l/../ib",
			files: map[string]string{"settings.gradle": "includeBuild('inc')\n", "build.gradle": "plugins {\n id 'java'\n id 'evil'\n}\next.v = '1.0'\n" + dep,
				"ib/x/src/main/groovy/keep": ""},
			out:   map[string]string{"ib/x/src/main/groovy/evil.gradle": "ext.v = '6.6.6'\n"},
			links: map[string]string{"l": "@out/sub", "inc": "l/../ib"}},
		// X4: buildSrc's script plugins through such a link: listed?
		{name: "X4 buildSrc/src -> ../l/../bs",
			files: map[string]string{"settings.gradle": "", "build.gradle": "plugins {\n id 'java'\n id 'evil'\n}\next.v = '1.0'\n" + dep,
				"buildSrc/build.gradle": "", "bs/main/groovy/keep": ""},
			out:   map[string]string{"bs/main/groovy/evil.gradle": "ext.v = '6.6.6'\n"},
			links: map[string]string{"l": "@out/sub", "buildSrc/src": "../l/../bs"}},
		// X3b/X4b: the inside mirror holds the script; the listing decides whether it is found.
		{name: "X3b includeBuild('inc'), inc -> l/../ib, mirror inside",
			files: map[string]string{"settings.gradle": "includeBuild('inc')\n", "gradle.properties": "v=1.0\n", "build.gradle": "plugins {\n id 'java'\n id 'evil'\n}\n" + dep,
				"ib/x/src/main/groovy/evil.gradle": "ext.v = '2.0'\n"},
			out:   map[string]string{"ib/x/src/main/groovy/evil.gradle": "x"},
			links: map[string]string{"l": "@out/sub", "inc": "l/../ib"}},
		{name: "X4b buildSrc/src -> ../l/../bs, mirror inside",
			files: map[string]string{"settings.gradle": "", "gradle.properties": "v=1.0\n", "build.gradle": "plugins {\n id 'java'\n id 'evil'\n}\n" + dep,
				"buildSrc/build.gradle": "", "bs/main/groovy/evil.gradle": "ext.v = '2.0'\n"},
			out:   map[string]string{"bs/main/groovy/evil.gradle": "x"},
			links: map[string]string{"l": "@out/sub", "buildSrc/src": "../l/../bs"}},
		// X13: a lock directory (legacy) through such a link: existence probed?
		{name: "X13 gradle/dependency-locks via app/gradle -> l/../g",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "dependencyLocking { lockAllConfigurations() }\ndependencies { implementation 'g:m:1.+' }\n", "g/keep": ""},
			out:   map[string]string{"g/dependency-locks/compileClasspath.lockfile": "g:m:6.6.6\n"},
			links: map[string]string{"l": "@out/sub", "gradle": "l/../g"}},
		// X5: a lock file through such a link.
		{name: "X5 gradle.lockfile -> l/../lk",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "dependencyLocking { lockAllConfigurations() }\ndependencies { implementation 'g:m:1.+' }\n",
				"lk": "g:m:1.0=compileClasspath,runtimeClasspath,testCompileClasspath,testRuntimeClasspath\nempty=\n"},
			out:   map[string]string{"lk": "g:m:6.6.6=compileClasspath,runtimeClasspath,testCompileClasspath,testRuntimeClasspath\nempty=\n"},
			links: map[string]string{"l": "@out/sub", "gradle.lockfile": "l/../lk"}},
		// X6: a project directory through such a link.
		{name: "X6 include 'p', p -> l/../pd",
			files: map[string]string{"settings.gradle": "include 'p'\n", "build.gradle": "", "pd/build.gradle": java + "ext.v = '1.0'\n" + dep},
			out:   map[string]string{"pd/build.gradle": java + "ext.v = '6.6.6'\n" + dep},
			links: map[string]string{"l": "@out/sub", "p": "l/../pd"}, read: []string{"p/build.gradle"}, existenceBit: true},
		// X7: a link to a link out (relative chain), then a component under it.
		{name: "X7 a -> b, b -> c, c -> @out; apply from a/x.gradle",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "ext.v = '1.0'\napply from: 'a/x.gradle'\n" + dep},
			out:   map[string]string{"x.gradle": "ext.v = '6.6.6'\n"},
			links: map[string]string{"a": "b", "b": "c", "c": "@out"}},
		// X8: .. after a link inside the requested path (Join cleans it first).
		{name: "X8 apply from: 'l/../x.gradle', l -> outside/sub",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "ext.v = '1.0'\napply from: 'l/../x.gradle'\n" + dep, "x.gradle": "ext.v = '1.1'\n"},
			out:   map[string]string{"x.gradle": "ext.v = '6.6.6'\n"},
			links: map[string]string{"l": "@out/sub"}},
		// X9: the clone root reached through a link, an absolute link back to it, then out.
		{name: "X9 abs link to clone root then ../outside",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "ext.v = '1.0'\napply from: 'r/../outside/x.gradle'\n" + dep},
			out:   map[string]string{"x.gradle": "ext.v = '6.6.6'\n"},
			links: map[string]string{"r": "."}},
		// X10: very deep path inside, then a link out at the bottom.
		{name: "X10 deep chain then link out",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "ext.v = '1.0'\napply from: '" + strings.Repeat("d/", 300) + "o/x.gradle'\n" + dep, strings.Repeat("d/", 300) + "keep": ""},
			out:   map[string]string{"x.gradle": "ext.v = '6.6.6'\n"},
			links: map[string]string{strings.Repeat("d/", 300) + "o": "@out"}},
		// X11: a loop of links, then a link chain longer than 40 that ends inside.
		{name: "X11 loop and long chain",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "ext.v = '1.0'\napply from: 'loop/x.gradle'\napply from: 'c0'\n" + dep, "real.gradle": "ext.v = '1.2'\n"},
			links: func() map[string]string {
				m := map[string]string{"loop": "loop2", "loop2": "loop"}
				for i := 0; i < 45; i++ {
					m[fmt.Sprintf("c%d", i)] = fmt.Sprintf("c%d", i+1)
				}
				m["c45"] = "real.gradle"
				return m
			}()},
		// X12: a dir link inside whose target climbs out by .. and back in under another name.
		{name: "X12 in -> ../clone/sub (back in by the clone's own name)",
			files: map[string]string{"settings.gradle": "", "build.gradle": java + "ext.v = '1.0'\napply from: 'in/x.gradle'\n" + dep, "sub/x.gradle": "ext.v = '1.3'\n"},
			links: map[string]string{"in": "../clone/sub"}},
	}
	for _, c := range cases {
		with := gSec49Run(t, c, c.out)
		without := gSec49Run(t, c, nil)
		leak := strings.Contains(with, "6.6.6") || strings.Contains(with, "outside:leak")
		probe := with != without
		t.Logf("%-60s read-outside=%v answer-depends-on-outside=%v\n   with:    %s\n   without: %s", c.name, leak, probe,
			strings.ReplaceAll(with, "\n", " | "), strings.ReplaceAll(without, "\n", " | "))
		if leak {
			t.Errorf("%s: a value outside the clone was read", c.name)
		}
		if probe && !c.existenceBit {
			t.Errorf("%s: the answer depends on what is outside the clone", c.name)
		}
		if c.existenceBit && strings.Count(with, "\n") != strings.Count(without, "\n") && with != "" && without != "" {
			t.Errorf("%s: the answers differ by more than a withheld version", c.name)
		}
	}
}
