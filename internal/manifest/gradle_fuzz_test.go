// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// FuzzGradleBuild runs the settings and project evaluators over a build of
// three files: a settings file, the root's build file and a subproject's.
// The seed corpus is every tree of testdata/gradle_corpus, so the ordinary
// run of the package evaluates them all once (review 46, H1: a closure as
// a settings value panicked the reading of a whole repository). Nothing may
// panic: a panic recovered by evalAt is reported here as a failure too.
func FuzzGradleBuild(f *testing.F) {
	files, _ := filepath.Glob(filepath.Join(gcDir, "*", "*.json"))
	for _, p := range files {
		raw, err := os.ReadFile(p)
		if err != nil {
			f.Fatal(err)
		}
		var c gcCase
		if err := json.Unmarshal(raw, &c); err != nil {
			f.Fatal(err)
		}
		sub := c.Files["app/build.gradle"] + c.Files["tool/build.gradle"]
		f.Add(c.Files["settings.gradle"], c.Files["build.gradle"], sub)
	}
	// Review 46's shapes.
	f.Add("def noop = { }\ninclude 'app'\n", "ext.f = { n -> n }\n", "dependencies { implementation 'g:m:1' }\n")
	f.Add("gradle.ext.f = { }\ninclude 'app'\n", "", "")
	f.Fuzz(func(t *testing.T, settings, build, sub string) {
		root := t.TempDir()
		for rel, body := range map[string]string{"settings.gradle": "include 'app'\n" + settings, "build.gradle": build, "app/build.gradle": sub} {
			p := filepath.Join(root, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		w := NewWalk(root, nil)
		for _, rel := range []string{"build.gradle", "app/build.gradle"} {
			_ = w.Read(filepath.Join(root, filepath.FromSlash(rel)), Options{})
		}
		for _, e := range w.gradle.evals {
			if e.broken != nil && len(e.broken.Error()) > 0 && e.broken != errGradleCatalogueRefused && e.broken != errPropertiesMalformed {
				t.Fatalf("the reader failed: %v", e.broken)
			}
		}
	})
}
