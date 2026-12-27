// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A pom that cannot be read as a tree is read by its text alone
// (parsePomVersions). That reader had a scope switch of its own, which knew
// "test" and "provided" and stored every other scope as runtime, Maven's
// compile-only included, while the tree reader stores it as build tooling
// (mvnRowScope, with Maven 3.10.3's answers). There is one mapping now: this
// test gives both readers' answers for every scope and for a plugin's
// dependency, and they must be the same.
func TestThePomTextReaderStoresAScopeAsTheTreeReaderDoes(t *testing.T) {
	for scope, want := range map[string]string{
		"":             model.ScopeRuntime,
		"compile":      model.ScopeRuntime,
		"runtime":      model.ScopeRuntime,
		"system":       model.ScopeRuntime,
		"test":         model.ScopeTest,
		"provided":     model.ScopeBuild,
		"compile-only": model.ScopeBuild,
		"Compile-Only": model.ScopeRuntime, // no scope to Maven: it warns and builds on
		"bogus":        model.ScopeRuntime,
	} {
		line := ""
		if scope != "" {
			line = "<scope>" + scope + "</scope>"
		}
		pom := `<project><dependencies><dependency><groupId>g</groupId><artifactId>a</artifactId><version>1.0</version>` +
			line + `</dependency></dependencies></project>`
		deps, _ := parsePomVersions(pom, pomProfileEnv{})
		if len(deps) != 1 {
			t.Fatalf("scope %q: %d rows, want 1", scope, len(deps))
		}
		if deps[0].Type != want {
			t.Errorf("scope %q: the text reader stores %q, want %q", scope, deps[0].Type, want)
		}
		if tree := mvnRowScope(scope, false); tree != want {
			t.Errorf("scope %q: the tree reader's mapping gives %q, want %q", scope, tree, want)
		}
	}
	// A plugin's own dependency is build tooling whatever it writes.
	plugin := `<project><build><plugins><plugin><groupId>p</groupId><artifactId>q</artifactId><version>2</version>` +
		`<dependencies><dependency><groupId>g</groupId><artifactId>a</artifactId><version>1.0</version><scope>runtime</scope></dependency></dependencies>` +
		`</plugin></plugins></build></project>`
	found := false
	pluginDeps, _ := parsePomVersions(plugin, pomProfileEnv{})
	for _, d := range pluginDeps {
		if d.Name == "g:a" {
			found = true
			if d.Type != model.ScopeBuild {
				t.Errorf("a plugin's dependency is stored %q, want %q", d.Type, model.ScopeBuild)
			}
		}
	}
	if !found {
		t.Error("the plugin's dependency g:a was not read")
	}
}
