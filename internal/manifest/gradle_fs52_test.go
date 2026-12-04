// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
)

// Review 52, F1: links summed over the directories of a path, each
// directory reached through a chain of its own. A path follows at most 16
// links (a directory reached through links is opened from the clone's root
// in one call of at most 8, a name in it one more call); so a path the
// kernel follows past its limit is never read, and the sums review 52
// measured (33, 35, 42, 49, 88) are refused.
func TestLinksAreCountedOverTheWholePath(t *testing.T) {
	for _, shape := range []struct{ dirs, per, last int }{{4, 7, 4}, {4, 7, 6}, {5, 7, 7}, {6, 7, 7}, {10, 8, 8}, {1, 7, 7}, {2, 5, 5}} {
		base, err := filepath.EvalSymlinks(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		root := filepath.Join(base, "clone")
		dir, rel := root, ""
		for d := 0; d < shape.dirs; d++ {
			real := filepath.Join(dir, fmt.Sprintf("r%d", d))
			if err := os.MkdirAll(real, 0o755); err != nil {
				t.Fatal(err)
			}
			for i := 0; i < shape.per; i++ {
				target := fmt.Sprintf("l%d_%d", d, i+1)
				if i == shape.per-1 {
					target = fmt.Sprintf("r%d", d)
				}
				if err := os.Symlink(target, filepath.Join(dir, fmt.Sprintf("l%d_%d", d, i))); err != nil {
					t.Fatal(err)
				}
			}
			rel = filepath.Join(rel, fmt.Sprintf("l%d_0", d))
			dir = real
		}
		if err := os.WriteFile(filepath.Join(dir, "p.properties"), []byte("v=2.0\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		for i := 0; i < shape.last; i++ {
			target := fmt.Sprintf("f%d", i+1)
			if i == shape.last-1 {
				target = "p.properties"
			}
			if err := os.Symlink(target, filepath.Join(dir, fmt.Sprintf("f%d", i))); err != nil {
				t.Fatal(err)
			}
		}
		total := shape.dirs*shape.per + shape.last
		tr := newGradleTree(root, nil)
		_, ok := tr.gradleFile(filepath.Join(root, rel, "f0"))
		tr.Close()
		if ok && total > 16 {
			t.Errorf("%d links over %d directories: read; at most 16 are followed", total, shape.dirs)
		}
		if !ok && total <= 8 {
			t.Errorf("%d links: refused; one call follows 8", total)
		}
	}
}

// Review 52, F4: a path longer than the platform's PATH_MAX is refused
// (made below the root through openat, as a clone can hold one).
func TestAPathLongerThanPathMaxIsRefused(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(base, "clone")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	name := strings.Repeat("d", 200)
	rel := ""
	for len(filepath.Join(root, rel)) <= gradleOSPathMax() {
		rel = filepath.Join(rel, name)
		if err := r.Mkdir(rel, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.WriteFile(filepath.Join(rel, "p.properties"), []byte("v=2.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	tr := newGradleTree(root, nil)
	defer tr.Close()
	if _, ok := tr.gradleFile(filepath.Join(root, rel, "p.properties")); ok {
		t.Error("a path longer than PATH_MAX was read")
	}
	// Refused by the resolver's rule, never taken to be missing: Gradle may
	// read it, so what it would give is unknown (gradleExists).
	if !tr.gradleExists(filepath.Join(root, rel, "p.properties")) {
		t.Error("a path longer than PATH_MAX was taken to be missing; it is a refusal, not an absence")
	}
}

// SR-5 (review 52): only a missing name is absent. Any other error of the
// file system (here a descriptor limit, injected) leaves the build unread,
// never a file taken to be missing.
func TestAnErrorOtherThanMissingLeavesTheBuildUnread(t *testing.T) {
	root := t.TempDir()
	for rel, body := range map[string]string{"settings.gradle": "rootProject.name = 'rw'\n", "gradle.properties": "v=2.0\n",
		"build.gradle": "apply plugin: 'java'\next.v = findProperty('v') ?: '1.0'\ndependencies { implementation \"g:m:$v\" }\n"} {
		if err := os.WriteFile(filepath.Join(root, rel), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	old := gradleStatHook
	t.Cleanup(func() { gradleStatHook = old })
	gradleStatHook = func(r *os.Root, name string) (os.FileInfo, error) {
		if filepath.Base(name) == "gradle.properties" {
			return nil, &os.PathError{Op: "statat", Path: name, Err: syscall.EMFILE}
		}
		return r.Stat(name)
	}
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, "build.gradle"), Options{})
	for _, dep := range d.Deps {
		if dep.Version == "1.0" {
			t.Errorf("gradle.properties could not be stat'ed (EMFILE) and was taken to be missing: g:m at 1.0")
		}
	}
	if d.Failure == nil {
		t.Errorf("the build was read; a file it needs could not be stat'ed: %+v", d.Deps)
	}
}

// Review 52: a reading's owner closes it, and a closed reading holds no
// root open.
func TestAClosedReadingHoldsNoRoot(t *testing.T) {
	root := t.TempDir()
	for rel, body := range map[string]string{"settings.gradle": "include 'a', 'b'\n", "build.gradle": "",
		"a/build.gradle": "apply plugin: 'java'\ndependencies { implementation 'g:m:1.0' }\n",
		"b/build.gradle": "apply plugin: 'java'\ndependencies { implementation 'g:n:1.0' }\n"} {
		if err := os.MkdirAll(filepath.Dir(filepath.Join(root, rel)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, rel), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	w := NewWalk(root, nil)
	for _, rel := range []string{"a/build.gradle", "b/build.gradle"} {
		w.Read(filepath.Join(root, rel), Options{})
	}
	if w.gradle.gradleOpenRoots() == 0 {
		t.Fatal("the reading opened no root: the test reads nothing")
	}
	w.Close()
	if n := w.gradle.gradleOpenRoots(); n != 0 {
		t.Errorf("%d roots open after Close", n)
	}
}

// gradleDeepBuild writes a build of n projects, each in its own chain of
// directories depth deep (review 52's D shape, small).
func gradleDeepBuild(t *testing.T, n, depth int) (root string, read string) {
	t.Helper()
	root = t.TempDir()
	files := map[string]string{"build.gradle": ""}
	var inc strings.Builder
	for i := 0; i < n; i++ {
		d := fmt.Sprintf("q%d/", i) + strings.Repeat("d/", depth-1)
		fmt.Fprintf(&inc, "include 'p%d'\nproject(':p%d').projectDir = file('%s')\n", i, i, strings.TrimSuffix(d, "/"))
		files[d+"build.gradle"] = "apply plugin: 'java'\ndependencies { implementation \"g:m:$v\" }\n"
		files[d+"gradle.properties"] = "v=2.0\n"
	}
	files["settings.gradle"] = inc.String()
	for rel, body := range files {
		p := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root, filepath.Join(root, "q1", filepath.FromSlash(strings.Repeat("d/", depth-1)), "build.gradle")
}

// Review 52's round: a kept directory root holds every directory above it
// in the kernel (macOS: one vnode table for the machine; 3,000 projects 120
// deep, each kept, ran it out and every process got ENFILE). The bound
// counts the directories held, each once: here 12 projects 20 deep hold
// 240 directories, 12 roots; with the bound at 60 at most 60 are held at
// any time, though 12 roots are far under it.
func TestTheKeptRootsHoldNoMoreDirectoriesThanTheBound(t *testing.T) {
	was := gradleRootCacheMax
	gradleRootCacheMax = 60
	t.Cleanup(func() { gradleRootCacheMax = was })
	root, read := gradleDeepBuild(t, 12, 20)
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(read, Options{})
	if d.Failure != nil || len(d.Deps) != 1 || d.Deps[0].Version != "2.0" {
		t.Fatalf("the build: %v %+v; want g:m 2.0", d.Failure, d.Deps)
	}
	// The bound holds after every keep (keepDirRoot closes the oldest
	// before it returns), so it holds at the end.
	held := map[string]bool{}
	for rel := range w.gradle.fs.dirRoots {
		for a := rel; a != "." && a != ""; a = filepath.Dir(a) {
			held[a] = true
		}
	}
	maxHeld, maxRoots := len(held), len(w.gradle.fs.dirRoots)
	if maxRoots == 0 {
		t.Fatal("no root was kept: the test measures nothing")
	}
	if maxHeld > gradleRootCacheMax {
		t.Errorf("the kept roots held %d directories (%d roots); the bound is %d", maxHeld, maxRoots, gradleRootCacheMax)
	}
}

// Review 52, F3: every step the resolver takes is charged to the work
// bound, so a build that asks little evaluation but a deep walk of the
// file system for every project is refused whole past the bound, not read
// for as long as it takes. The same build is read under the real bound.
func TestTheResolversStepsAreChargedToTheWorkBound(t *testing.T) {
	work := func(depth int) (int, string) {
		root, read := gradleDeepBuild(t, 20, depth)
		w := NewWalk(root, nil)
		defer w.Close()
		d := w.Read(read, Options{})
		if d.Failure != nil || len(d.Deps) != 1 || d.Deps[0].Version != "2.0" {
			t.Fatalf("%d deep, under the real bound: %v %+v; want g:m 2.0", depth, d.Failure, d.Deps)
		}
		n := 0
		for _, e := range w.gradle.evals {
			n = max(n, e.work)
		}
		return n, root
	}
	// The same build one directory deep: its tokens are the deep one's (a
	// path is one string), its walks short.
	shallow, _ := work(1)
	deep, _ := work(50)
	if deep < 10*shallow {
		t.Fatalf("work %d one deep, %d fifty deep: the walks are not charged", shallow, deep)
	}
	root, read := gradleDeepBuild(t, 20, 50)
	was := gradleEvalWorkLimit
	gradleEvalWorkLimit = shallow * 2
	t.Cleanup(func() { gradleEvalWorkLimit = was })
	w2 := NewWalk(root, nil)
	defer w2.Close()
	d2 := w2.Read(read, Options{})
	if d2.Failure == nil || !errors.Is(d2.Failure, errGradleBuildTooCostly) || len(d2.Deps) != 0 {
		t.Errorf("the bound at twice the evaluation's tokens: failure %v, %d rows; want errGradleBuildTooCostly and none", d2.Failure, len(d2.Deps))
	}
}

// gradleOpenRoots counts the roots a reading holds open (the clone's and
// the kept directories'), for the test that a closed reading holds none.
func (t *gradleTree) gradleOpenRoots() int {
	n := len(t.fs.dirRoots)
	if t.fs.root != nil {
		n++
	}
	return n
}

// The resolver's own refusals are known by what os.Root and the kernel
// return for them (a path out of the clone, a loop, a name under a file);
// a descriptor limit is not one of them. If Go changes its text for a path
// that leaves the root, this fails rather than every such path becoming a
// build left unread.
func TestTheRuleRefusalsAreKnown(t *testing.T) {
	outside := t.TempDir()
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "f"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "d"), 0o755); err != nil {
		t.Fatal(err)
	}
	for name, target := range map[string]string{"out": outside, "loop": "loop2", "loop2": "loop", "up": "../" + filepath.Base(outside)} {
		if err := os.Symlink(target, filepath.Join(root, name)); err != nil {
			t.Fatal(err)
		}
	}
	r, err := os.OpenRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	// As every reading does when it opens the clone's root (review 53, M3:
	// the escape is known by os.Root's own error, derived once).
	gradleNoteEscapes(r)
	if gradleEscapesErr() == nil {
		t.Fatal("os.Root's error for a path that leaves it could not be derived")
	}
	for _, name := range []string{"out/x", "up/x", "../x", "loop/x", "f/x", "d/../../x"} {
		_, err := r.Stat(name)
		if err == nil || errors.Is(err, fs.ErrNotExist) && name != "f/x" {
			t.Errorf("%s: %v; want a refusal", name, err)
			continue
		}
		if !gradleRuleRefusal(err) || gradleRefused(err) {
			t.Errorf("%s: %v is not known as the resolver's own refusal", name, err)
		}
	}
	emfile := &os.PathError{Op: "openat", Path: "x", Err: syscall.EMFILE}
	if gradleRuleRefusal(emfile) || !gradleRefused(emfile) {
		t.Errorf("EMFILE is taken for a refusal by rule")
	}
	// A missing name is not a refusal at all, nor is a file asked for as a
	// directory (review 53, M1).
	if _, err := r.Stat("nothere"); gradleRuleRefusal(err) || gradleRefused(err) {
		t.Errorf("a missing name (%v) is taken for a refusal", err)
	}
	if gradleRefused(errGradleNotADir) {
		t.Errorf("a file asked for as a directory is taken for a refusal")
	}
}
