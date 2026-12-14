// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Review 47's lock-state security probes (par/review-47), kept: no lock file,
// catalogue or project outside the clone is read, through any path or
// link; a lock file the reader may not read is not known (never the
// declaration's version where Gradle would read a lock).

package manifest

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestTheLockStateReadsNothingOutsideTheClone(t *testing.T) {
	base := t.TempDir()
	if r, err := filepath.EvalSymlinks(base); err == nil {
		base = r
	}
	outside := filepath.Join(base, "outside")
	clone := filepath.Join(base, "clone")
	w := func(p, s string) {
		_ = os.MkdirAll(filepath.Dir(p), 0o755)
		if err := os.WriteFile(p, []byte(s), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	lock := "g:m:6.6.6=compileClasspath,runtimeClasspath,testCompileClasspath,testRuntimeClasspath\nempty=annotationProcessor,testAnnotationProcessor\n"
	w(filepath.Join(outside, "a.lockfile"), lock)
	w(filepath.Join(outside, "gradle.lockfile"), lock)
	w(filepath.Join(outside, "compileClasspath.lockfile"), "g:m:6.6.6\n")
	w(filepath.Join(outside, "libs.versions.toml"), "[libraries]\nmm = \"g:m:6.6.6\"\n")
	w(filepath.Join(outside, "gradle.properties"), "v=6.6.6\n")
	dep := "apply plugin: 'java'\ndependencies { implementation 'g:m:1.0' }\n"
	type c struct {
		name  string
		files map[string]string
		links map[string]string
	}
	la := "dependencyLocking { lockAllConfigurations() }\n"
	cases := []c{
		{"lockFile absolute outside", map[string]string{"settings.gradle": "", "build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockFile = file('" + filepath.Join(outside, "a.lockfile") + "')\n}\n" + dep}, nil},
		{"lockFile dotdot", map[string]string{"settings.gradle": "", "build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockFile = file('../outside/a.lockfile')\n}\n" + dep}, nil},
		{"lockFile through dir link out", map[string]string{"settings.gradle": "", "build.gradle": "dependencyLocking {\n lockAllConfigurations()\n lockFile = file(\"$rootDir/lnk/a.lockfile\")\n}\n" + dep}, map[string]string{"lnk": outside}},
		{"gradle.lockfile link out", map[string]string{"settings.gradle": "", "build.gradle": la + dep}, map[string]string{"gradle.lockfile": filepath.Join(outside, "gradle.lockfile")}},
		{"legacy lock dir link out", map[string]string{"settings.gradle": "", "build.gradle": la + dep}, map[string]string{"gradle/dependency-locks": outside}},
		{"gradle dir link out (catalogue + legacy)", map[string]string{"settings.gradle": "", "build.gradle": la + "apply plugin: 'java'\ndependencies { implementation libs.mm }\n"}, map[string]string{"gradle": outside}},
		// A project directory that is a link out of the clone: its
		// gradle.properties is outside, and a row of the root's file reads
		// it for that project (gradleFile resolves every link of a path,
		// not only the last: a lock file through a directory link out was
		// read while review 47 was taken).
		{"project dir link out, its properties", map[string]string{"settings.gradle": "include 'a'\n",
			"build.gradle": "allprojects { apply plugin: 'java'\n dependencies { implementation \"g:m:${findProperty('v') ?: '1.0'}\" } }\n"}, map[string]string{"a": outside}},
		{"project dir link out with lockfile", map[string]string{"settings.gradle": "include 'a'\n", "build.gradle": "allprojects { " + la + " }\n"}, map[string]string{"a": outside}},
	}
	for _, tc := range cases {
		_ = os.RemoveAll(clone)
		for p, s := range tc.files {
			w(filepath.Join(clone, filepath.FromSlash(p)), s)
		}
		for l, target := range tc.links {
			p := filepath.Join(clone, filepath.FromSlash(l))
			_ = os.MkdirAll(filepath.Dir(p), 0o755)
			if err := os.Symlink(target, p); err != nil {
				t.Fatal(err)
			}
		}
		d := NewWalk(clone, nil).Read(filepath.Join(clone, "build.gradle"), Options{})
		leak := false
		var got []string
		for _, dep := range d.Deps {
			got = append(got, dep.Name+"="+dep.Version+"/"+dep.VersionReason)
			if strings.Contains(dep.Version, "6.6.6") {
				leak = true
			}
		}
		t.Logf("SEC %-45s leak=%v failure=%v rows=%v", tc.name, leak, d.Failure, got)
		if leak {
			t.Errorf("%s: read outside the clone: %v", tc.name, got)
		}
		if strings.Contains(tc.name, "link out") && !strings.Contains(tc.name, "project dir") && !strings.Contains(tc.name, "catalogue") {
			for _, dep := range d.Deps {
				if dep.Version != "" {
					t.Errorf("%s: %s at %q; a lock file Gradle reads and the reader may not is not known", tc.name, dep.Name, dep.Version)
				}
			}
		}
	}
}
