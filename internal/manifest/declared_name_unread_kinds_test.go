// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// The distribution page's table of recognised manifests said what the name
// reader extracts from each kind. For eight kinds it named a field
// (`<PackageId>`, `app:`, `name:` ...) that no reader looks for: the file is
// listed, its type is recorded, and its declared name is empty. The page now
// says so. This pins the code's side of that table: a manifest of each of
// those kinds that DOES write a name gives none, so a reader added for one of
// them fails here until the page's row is changed with it.
func TestManifestKindsWhoseDeclaredNameIsNotRead(t *testing.T) {
	for file, content := range map[string]string{
		"build.gradle":     "group = 'org.example'\nrootProject.name = 'widget'\n",
		"build.gradle.kts": "group = \"org.example\"\n",
		"mix.exs":          "defmodule Widget.MixProject do\n  def project do\n    [app: :widget, version: \"1.0.0\"]\n  end\nend\n",
		"Package.swift":    "let package = Package(name: \"Widget\")\n",
		"pubspec.yaml":     "name: widget\nversion: 1.0.0\n",
		"Widget.csproj":    "<Project><PropertyGroup><PackageId>Example.Widget</PackageId></PropertyGroup></Project>",
		"Widget.fsproj":    "<Project><PropertyGroup><PackageId>Example.Widget</PackageId></PropertyGroup></Project>",
		"Widget.vbproj":    "<Project><PropertyGroup><PackageId>Example.Widget</PackageId></PropertyGroup></Project>",
		"widget.cabal":     "name: widget\nversion: 1.0.0\n",
		"conanfile.py":     "class Widget(ConanFile):\n    name = \"widget\"\n",
		"conanfile.txt":    "[requires]\nzlib/1.2.13\n",
		"Widget.podspec":   "Pod::Spec.new do |s|\n  s.name = 'Widget'\nend\n",
	} {
		if got := declaredNameAs0304(t, file, content); got != "" {
			t.Errorf("%s: the declared name is %q; the distribution page says this kind's name is not read. If a reader was added, change the page's row with it", file, got)
		}
	}
	// What must still work: the kinds the page says ARE read give their name.
	for file, c := range map[string]struct{ content, want string }{
		"package.json":   {`{"name":"widget"}`, "widget"},
		"composer.json":  {`{"name":"acme/widget"}`, "acme/widget"},
		"Cargo.toml":     {"[package]\nname = \"widget\"\n", "widget"},
		"go.mod":         {"module example.org/widget\n\ngo 1.22\n", "example.org/widget"},
		"widget.gemspec": {"Gem::Specification.new do |s|\n  s.name = 'widget'\nend\n", "widget"},
	} {
		if got := declaredNameAs0304(t, file, c.content); got != c.want {
			t.Errorf("%s: the declared name is %q, want %q", file, got, c.want)
		}
	}
}
