// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// wb9Shape adds one of the hostile trees of the whole-branch review of
// 0.29.315 to 0.29.327, round 9, C9-1 (WB/r9-C/gen/walk.py) under the
// included build at root/inc: a chain of n directories with one file at
// its end; a 30-deep chain with n directories, a file in each, at its end
// (deepfan); n directories of 100 .java files each, nine levels down
// (java). None holds a script plugin.
func wb9Shape(t *testing.T, root, kind string, n int) {
	t.Helper()
	inc := filepath.Join(root, "inc")
	mk := func(p string) {
		if err := os.MkdirAll(p, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	touch := func(p string) {
		if err := os.WriteFile(p, nil, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	switch kind {
	case "chain":
		// Made a name at a time from the one above (os.Root): the path
		// is longer than the kernel takes whole.
		mk(inc)
		r, err := os.OpenRoot(inc)
		if err != nil {
			t.Fatal(err)
		}
		for range n {
			if err := r.Mkdir("c", 0o755); err != nil {
				t.Fatal(err)
			}
			next, err := r.OpenRoot("c")
			_ = r.Close()
			if err != nil {
				t.Fatal(err)
			}
			r = next
		}
		if err := r.WriteFile("f", nil, 0o644); err != nil {
			t.Fatal(err)
		}
		_ = r.Close()
	case "deepfan":
		base := filepath.Join(inc, strings.Repeat("c"+string(filepath.Separator), 30))
		for i := range n {
			d := filepath.Join(base, fmt.Sprintf("d%d", i))
			mk(d)
			touch(filepath.Join(d, "f"))
		}
	case "java":
		for p := range n {
			d := filepath.Join(inc, "src", "main", "java", "org", "example", fmt.Sprintf("p%d", p), "q")
			mk(d)
			for i := range 100 {
				touch(filepath.Join(d, fmt.Sprintf("F%d.java", i)))
			}
		}
	default:
		t.Fatalf("no shape %q", kind)
	}
}

// wb9IncTree is the p fixture (wb8pTree) with the included build inc in
// pluginManagement: the root asks for y 1.0, a for x with no version, and
// pluginManagement gives x 2.0. more holds inc's files.
func wb9IncTree(more map[string]string) map[string]string {
	m := map[string]string{"settings.gradle": "rootProject.name = 'inc'\n", "build.gradle": "\n"}
	for k, v := range more {
		m[k] = v
	}
	return wb8pTree("inc", true, m)
}

// wb9ReadShape writes files, adds the shape, and reads a's and the root's
// plugin rows.
func wb9ReadShape(t *testing.T, files map[string]string, kind string, n int) (a, rootRows string, failure error) {
	t.Helper()
	root := writeTree(t, files)
	wb9Shape(t, root, kind, n)
	read := func(rel string) (string, error) {
		w := NewWalk(root, nil)
		defer w.Close()
		d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
		var out []string
		for _, x := range d.Deps {
			if !strings.HasSuffix(x.Name, ".gradle.plugin") {
				continue
			}
			if x.Version != "" {
				out = append(out, x.Name+":"+x.Version)
			} else {
				out = append(out, x.Name+"/"+x.VersionReason)
			}
		}
		if d.Failure != nil {
			return strings.Join(out, " "), d.Failure
		}
		return strings.Join(out, " "), nil
	}
	a, failure = read("a/build.gradle")
	if failure != nil {
		return a, "", failure
	}
	rootRows, failure = read("build.gradle")
	return a, rootRows, failure
}

// The whole-branch review of 0.29.315 to 0.29.327, round 9, C9-1 (L10 of
// B8-3, B8-4, C8-2): the walk of an included build for nested script
// plugins was charged to the evaluation's work bound, every file at the
// full price of os.Root's steps from the included directory, so a large
// tree with nothing that marks refused the WHOLE root build: a 900-deep
// chain after 17 s, 30,000 directories under a 30-deep chain after 9 s,
// 250,000 .java files after 1.7 s, where 0.29.326 read each in
// milliseconds (WB/r9-C/out/*.326.pout, *.327.pout). The walk is never
// charged to the evaluation: with its bound lowered below what the walk
// costs (the evaluation itself costs far less), every shape reads the root
// build and its rows, the walk finishing and finding no script, so a's x
// is pluginManagement's 2.0 (Gradle 9.9.3 declares it where no included
// build gives the plugin, WB/r8-B/out/oracle-p.txt p10). The real shapes,
// smaller: the bound is lowered with them.
func TestWB9IncludedBuildWalkNeverRefusesTheBuild(t *testing.T) {
	was := gradleEvalWorkLimit
	t.Cleanup(func() { gradleEvalWorkLimit = was })
	gradleEvalWorkLimit = 200_000
	x2, y1 := wb4oX+":2.0", wb4oY+":1.0"
	for _, c := range []struct {
		kind string
		n    int
	}{
		{"chain", 120},    // about 2.8e6 of walk
		{"deepfan", 2000}, // about 1.7e7
		{"java", 60},      // 6,000 files, about 1.3e6
	} {
		a, rootRows, failure := wb9ReadShape(t, wb9IncTree(nil), c.kind, c.n)
		if failure != nil {
			t.Errorf("%s %d: the build is refused: %v", c.kind, c.n, failure)
			continue
		}
		if a != x2 || rootRows != y1 {
			t.Errorf("%s %d: a %q, root %q; want a %q, root %q", c.kind, c.n, a, rootRows, x2, y1)
		}
	}
}

// What must still work beside it: a real script plugin two levels down
// (plugins/conv, Gradle 9.9.3 declares no row for a's x,
// WB/r8-B/out/oracle-p.txt p12, p13) is found in the large tree, and the
// build is read.
func TestWB9IncludedBuildWalkStillFindsANestedScript(t *testing.T) {
	was := gradleEvalWorkLimit
	t.Cleanup(func() { gradleEvalWorkLimit = was })
	gradleEvalWorkLimit = 200_000
	withheld, y1 := wb4oX+"/value_not_read", wb4oY+":1.0"
	files := wb9IncTree(map[string]string{"settings.gradle": "rootProject.name = 'inc'\ninclude 'plugins:conv'\n",
		"plugins/conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\n", "plugins/conv/src/main/groovy/com.example.x.gradle": "plugins { id 'base' }\n"})
	for _, kind := range []string{"chain", "deepfan", "java"} {
		a, rootRows, failure := wb9ReadShape(t, files, kind, 60)
		if failure != nil || a != withheld || rootRows != y1 {
			t.Errorf("%s: a %q, root %q, %v; want a %q, root %q", kind, a, rootRows, failure, withheld, y1)
		}
	}
}

// The whole-branch review of 0.29.315 to 0.29.327, round 9, B9-3: the walk
// did not follow links, so an included build whose project directory is
// reached through one (n01: plugins -> ../shared/plugins; n02: conv ->
// ../shared/conv, one level, which the one-level search does not follow
// either; n03: plugins/conv/src -> ../../../shared/src) let a's
// versionless x take pluginManagement's 2.0, where Gradle, which follows
// links, declares no row: Gradle 9.9.3 on the twins with real directories,
// WB/r9-B/out/oracle-n.txt n01t, n02t (the root's y 1.0, nothing in a).
// 0.29.326 withheld n01 and n03. A link the walk meets is taken to hold
// one: withheld, never 2.0. A loop of links with no script (n04) is
// withheld too, an accepted cost of the honest hold; the twin with no link
// and no nested script keeps 2.0 (TestWB9IncludedBuildWalkNeverRefusesTheBuild).
func TestWB9IncludedBuildWalkTakesALinkToHoldAScript(t *testing.T) {
	withheld, y1 := wb4oX+"/value_not_read", wb4oY+":1.0"
	script := map[string]string{"build.gradle": "plugins { id 'groovy-gradle-plugin' }\n", "src/main/groovy/com.example.x.gradle": "plugins { id 'base' }\n"}
	tree := func(settings string, shared string, link, target string) string {
		files := wb9IncTree(map[string]string{"settings.gradle": settings})
		for k, v := range script {
			files[shared+"/"+k] = v
		}
		root := writeTree(t, files)
		p := filepath.Join(root, filepath.FromSlash(link))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, p); err != nil {
			t.Fatal(err)
		}
		return root
	}
	n03 := wb9IncTree(map[string]string{"settings.gradle": "rootProject.name = 'inc'\ninclude 'plugins:conv'\n",
		"plugins/conv/build.gradle": "plugins { id 'groovy-gradle-plugin' }\n"})
	n03["shared/src/main/groovy/com.example.x.gradle"] = "plugins { id 'base' }\n"
	n03root := writeTree(t, n03)
	if err := os.Symlink("../../../shared/src", filepath.Join(n03root, "inc", "plugins", "conv", "src")); err != nil {
		t.Fatal(err)
	}
	n04 := writeTree(t, wb9IncTree(map[string]string{"settings.gradle": "rootProject.name = 'inc'\ninclude 'conv'\n", "conv/build.gradle": "\n", "conv/x/keep": ""}))
	for _, l := range []struct{ name, target string }{{"up", ".."}, {"up2", "../.."}} {
		if err := os.Symlink(l.target, filepath.Join(n04, "inc", "conv", "x", l.name)); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		name, root string
	}{
		{"n01", tree("rootProject.name = 'inc'\ninclude 'plugins:conv'\n", "shared/plugins/conv", "inc/plugins", "../shared/plugins")},
		{"n02", tree("rootProject.name = 'inc'\ninclude 'conv'\n", "shared/conv", "inc/conv", "../shared/conv")},
		{"n03", n03root},
		{"n04 (cost)", n04},
	} {
		for _, r := range []struct{ rel, want string }{{"a/build.gradle", withheld}, {"build.gradle", y1}} {
			w := NewWalk(c.root, nil)
			d := w.Read(filepath.Join(c.root, filepath.FromSlash(r.rel)), Options{})
			w.Close()
			var got []string
			for _, x := range d.Deps {
				if !strings.HasSuffix(x.Name, ".gradle.plugin") {
					continue
				}
				if x.Version != "" {
					got = append(got, x.Name+":"+x.Version)
				} else {
					got = append(got, x.Name+"/"+x.VersionReason)
				}
			}
			if d.Failure != nil || strings.Join(got, " ") != r.want {
				t.Errorf("%s %s: %q %v; want %q", c.name, r.rel, got, d.Failure, r.want)
			}
		}
	}
}
