// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// Whole-branch review of 0.29.315-0.29.319, round 1, D-1: a build whose
// evaluation fails as a whole BEFORE its projects are known (a root
// gradle.properties Gradle refuses, the work bound passed in the settings,
// settings refused by the read bound) answered "no project's" for every
// custom-named build file of Spring's loop (a/a.gradle, b/b.gradle). Such a
// file was neither read nor claimed: the collector deleted its rows of an
// earlier cycle (Spring Framework: 475 module rows), while only the default
// files recorded the failure. Gradle 9.9.3 refuses such a build whole
// (this tree with gradle.properties x=\uZZZZ: rc 1, "Malformed \uxxxx
// encoding."; without it: a/a.gradle g:a-named:1.0, b/b.gradle
// g:b-named:1.0, nothing else), so no file of it is read; the reader now
// claims every .gradle file the failed build cannot place as a manifest
// that FAILED (the existing failure kind: the collector carries its earlier
// rows; a path with none carries nothing). A build that evaluates is
// unchanged.
func d1Tree() map[string]string {
	return map[string]string{
		"settings.gradle":    "include 'a', 'b'\nrootProject.children.each { p -> p.buildFileName = \"${p.name}.gradle\" }\n",
		"build.gradle":       "",
		"a/a.gradle":         gradleDep("a-named"),
		"b/b.gradle":         gradleDep("b-named"),
		"b/build.gradle":     gradleDep("b-default"),
		"gradle/deps.gradle": gradleDep("script"),
	}
}

// d1Read is customRead with the failure's error, for the kind check.
func d1Read(t *testing.T, root, rel string) (Declarations, string) {
	t.Helper()
	w := NewWalk(root, nil)
	defer w.Close()
	d := w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
	var out []string
	for _, x := range d.Deps {
		out = append(out, x.Name+":"+x.Version+"/"+x.VersionReason)
	}
	return d, strings.Join(out, " ")
}

func TestD1AFailedBuildClaimsItsCustomBuildFilesAsFailed(t *testing.T) {
	broken := func(name string, files map[string]string, wantErr error) {
		t.Helper()
		root := writeTree(t, files)
		for _, rel := range []string{"a/a.gradle", "b/b.gradle", "b/build.gradle", "gradle/deps.gradle"} {
			d, rows := d1Read(t, root, rel)
			if !d.Claimed || d.Kind != "build.gradle" || d.Failure == nil || rows != "" {
				t.Errorf("%s %s: claimed %v kind %q failure %v rows %q; want claimed as build.gradle, FAILED, no rows",
					name, rel, d.Claimed, d.Kind, d.Failure, rows)
				continue
			}
			if d.Failure.Reason != model.ManifestFailedParse {
				t.Errorf("%s %s: failure reason %q; want the existing failed_parse kind", name, rel, d.Failure.Reason)
			}
			if wantErr != nil && !errors.Is(d.Failure, wantErr) {
				t.Errorf("%s %s: failure %v; want %v", name, rel, d.Failure.Err, wantErr)
			}
		}
		// The settings file is never a build file.
		if d, _ := d1Read(t, root, "settings.gradle"); d.Claimed {
			t.Errorf("%s settings.gradle: claimed as %q", name, d.Kind)
		}
	}

	// A root gradle.properties Gradle refuses (malformed \uxxxx): the
	// reviewer's fixture t4.
	props := d1Tree()
	props["gradle.properties"] = "x=\\uZZZZ\n"
	broken("properties", props, nil)

	// The work bound passed while the settings are walked (their tokens
	// are charged first: 120,000 of them against a bound of 50,000, which the
	// walk's own look at the file system stays inside).
	func() {
		was := gradleEvalWorkLimit
		gradleEvalWorkLimit = 50000
		defer func() { gradleEvalWorkLimit = was }()
		files := d1Tree()
		files["settings.gradle"] += strings.Repeat("def v = 1\n", 30000)
		broken("work bound", files, errGradleBuildTooCostly)
	}()

	// The settings refused by the read bound (the child's memory): the
	// project set is not known and the build is not read.
	func() {
		restore := SetReadBound(func(path string, size int64) int64 {
			if filepath.Base(path) == "settings.gradle" {
				return 1
			}
			return 1 << 30
		})
		defer restore()
		broken("settings refused", d1Tree(), errGradleBuildPartUnread)
	}()
}

// The same build, read: unchanged (the named files' rows, the default file
// beside a named one with no version, a script not claimed).
func TestD1ABuildThatEvaluatesIsUnchanged(t *testing.T) {
	root := writeTree(t, d1Tree())
	for _, c := range []struct {
		rel, rows string
		claimed   bool
	}{
		{"a/a.gradle", "g:a-named:1.0/", true},
		{"b/b.gradle", "g:b-named:1.0/", true},
		{"b/build.gradle", "g:b-default:/not_a_project", true},
		{"gradle/deps.gradle", "", false},
	} {
		d, rows := d1Read(t, root, c.rel)
		if d.Claimed != c.claimed || d.Failure != nil || rows != c.rows {
			t.Errorf("%s: claimed %v failure %v rows %q; want %v, none, %q", c.rel, d.Claimed, d.Failure, rows, c.claimed, c.rows)
		}
	}
	// Settings the reader does not evaluate, in a build that does not fail:
	// no custom file is taken (as 0.29.316; TestCustomBuildFileUnderSettingsNotEvaluated).
	files := d1Tree()
	files["settings.gradle"] = "include 'a', 'b'\nrootProject.children.each { p ->\n    p.buildFileName = \"${p.name}.gradle\"\n    println p\n}\n"
	root = writeTree(t, files)
	for _, rel := range []string{"a/a.gradle", "b/b.gradle", "gradle/deps.gradle"} {
		if d, rows := d1Read(t, root, rel); d.Claimed {
			t.Errorf("untrusted settings %s: claimed with rows %q", rel, rows)
		}
	}
}

// A file too large to read (Walk.DeclaredKind, no read bound): once the
// failed build's evaluation is made, its custom files are claimed (recorded
// as manifests not read) as Read claims them.
func TestD1DeclaredKindAfterAFailedEvaluation(t *testing.T) {
	files := d1Tree()
	files["gradle.properties"] = "x=\\uZZZZ\n"
	root := writeTree(t, files)
	w := NewWalk(root, nil)
	defer w.Close()
	w.Read(filepath.Join(root, "b", "build.gradle"), Options{})
	for _, rel := range []string{"a/a.gradle", "gradle/deps.gradle"} {
		if kind, claimed := w.DeclaredKind(filepath.Join(root, filepath.FromSlash(rel)), Options{}); !claimed || kind != "build.gradle" {
			t.Errorf("%s after the failed evaluation: (%q, %v); want claimed as build.gradle", rel, kind, claimed)
		}
	}
}
