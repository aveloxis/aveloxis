// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

// Review 46's security probes (par/review-46/rv46_security_test.go), kept:
// nothing outside the clone is read, through any path or link.

package manifest

import (
	"os"
	"path/filepath"
	"testing"
)

func TestTheGradleReaderReadsNothingOutsideTheClone(t *testing.T) {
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
	w(filepath.Join(outside, "x.gradle"), "ext.v = '6.6.6'\n")
	w(filepath.Join(outside, "build.gradle"), "apply plugin: 'java'\ndependencies { implementation 'g:leak:6.6.6' }\n")
	w(filepath.Join(outside, "gradle.properties"), "v=6.6.6\n")
	w(filepath.Join(outside, "groovy", "evil.gradle"), "ext.v = '6.6.6'\n")
	type c struct {
		name  string
		files map[string]string
		links map[string]string
		read  string
	}
	dep := "apply plugin: 'java'\ndependencies { implementation \"g:m:$v\" }\n"
	cases := []c{
		{"apply from parent path", map[string]string{"settings.gradle": "", "build.gradle": "ext.v='1.0'\napply from: '../outside/x.gradle'\n" + dep}, nil, "build.gradle"},
		{"apply from absolute", map[string]string{"settings.gradle": "", "build.gradle": "ext.v='1.0'\napply from: '" + filepath.Join(outside, "x.gradle") + "'\n" + dep}, nil, "build.gradle"},
		{"apply from file() absolute", map[string]string{"settings.gradle": "", "build.gradle": "ext.v='1.0'\napply from: file('" + filepath.Join(outside, "x.gradle") + "')\n" + dep}, nil, "build.gradle"},
		{"apply from symlink file", map[string]string{"settings.gradle": "", "build.gradle": "ext.v='1.0'\napply from: 'x.gradle'\n" + dep}, map[string]string{"x.gradle": filepath.Join(outside, "x.gradle")}, "build.gradle"},
		{"apply from through symlinked dir", map[string]string{"settings.gradle": "", "build.gradle": "ext.v='1.0'\napply from: 'lnk/x.gradle'\n" + dep}, map[string]string{"lnk": outside}, "build.gradle"},
		{"apply from url", map[string]string{"settings.gradle": "", "build.gradle": "ext.v='1.0'\napply from: 'http://127.0.0.1:9/x.gradle'\n" + dep}, nil, "build.gradle"},
		{"apply from rootDir dotdot", map[string]string{"settings.gradle": "", "build.gradle": "ext.v='1.0'\napply from: \"$rootDir/../outside/x.gradle\"\n" + dep}, nil, "build.gradle"},
		{"settings projectDir parent", map[string]string{"settings.gradle": "include 'a'\nproject(':a').projectDir = file('../outside')\n", "build.gradle": "ext.v='1.0'\n", "a/build.gradle": dep}, nil, "a/build.gradle"},
		{"settings projectDir absolute", map[string]string{"settings.gradle": "include 'a'\nproject(':a').projectDir = file('" + outside + "')\n", "build.gradle": "ext.v='1.0'\n", "a/build.gradle": dep}, nil, "a/build.gradle"},
		{"settings projectDir rootDir dotdot", map[string]string{"settings.gradle": "include 'a'\nproject(':a').projectDir = new File(rootDir, '../outside')\n", "build.gradle": "ext.v='1.0'\n", "a/build.gradle": dep}, nil, "a/build.gradle"},
		{"project dir is a symlink out", map[string]string{"settings.gradle": "include 'a'\n", "build.gradle": "ext.v='1.0'\n"}, map[string]string{"a": outside}, "build.gradle"},
		{"gradle.properties symlink out", map[string]string{"settings.gradle": "", "build.gradle": dep}, map[string]string{"gradle.properties": filepath.Join(outside, "gradle.properties")}, "build.gradle"},
		{"project gradle.properties symlink out", map[string]string{"settings.gradle": "include 'a'\n", "build.gradle": "ext.v='1.0'\n", "a/build.gradle": dep}, map[string]string{"a/gradle.properties": filepath.Join(outside, "gradle.properties")}, "a/build.gradle"},
		{"buildSrc script dir symlink out", map[string]string{"settings.gradle": "", "buildSrc/build.gradle": "", "build.gradle": "plugins { id 'evil' }\next.v='1.0'\n" + dep}, map[string]string{"buildSrc/src/main/groovy": filepath.Join(outside, "groovy")}, "build.gradle"},
		{"settings symlink out", map[string]string{"build.gradle": "ext.v='1.0'\n" + dep}, map[string]string{"settings.gradle": filepath.Join(outside, "x.gradle")}, "build.gradle"},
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
		d := NewWalk(clone, nil).Read(filepath.Join(clone, filepath.FromSlash(tc.read)), Options{})
		leak := false
		var rows []string
		for _, x := range d.Deps {
			rows = append(rows, x.Name+"@"+x.Version+"/"+x.VersionReason)
			if x.Version == "6.6.6" || x.Name == "g:leak" {
				leak = true
			}
		}
		t.Logf("SEC %-40s leak=%t failure=%v rows=%v", tc.name, leak, d.Failure, rows)
		if leak {
			t.Errorf("%s: read outside the clone", tc.name)
		}
	}
}
