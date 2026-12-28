// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package distribution

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The rows a scan hands the store for one repository, RECORDED from the
// 0.30.4 scanner and compared byte for byte (0.30.5). In 0.30.5 the readers
// of a manifest's declared name, and the table that says which file is a
// manifest of which type, moved out of this package and out of the GitHub
// client into internal/manifest. The rows a scan returns are what the store
// writes to repo_distribution_manifest (path, type, declared name), what the
// vulnerability scan takes for the repository's own packages, and a row that
// changes rotates into the history table: the move must change none.
//
// testdata/recorded_scan_0304.txt was written by running recordedScanText
// below, with this same fixture, in a checkout of 0.30.4 (merge 50a0339b).
// It is not regenerated from this tree: a difference is a changed stored
// name, to be explained, never recorded over.

// recordedScanFiles is the repository of the fake forge: one file of every
// manifest type at the root or one directory down, files that are no
// manifest, and the ways a manifest ends without a name.
var recordedScanFiles = map[string]pomScanFile{
	"package.json":             {content: `{"name": "@scope/web", "version": "1.0.0"}`},
	"web/package.json":         {content: "\xef\xbb\xbf{\"name\":\"behind-a-bom\"}"},
	"broken/package.json":      {content: `{not json`},
	"big/package.json":         {tooLarge: true},
	"gone/package.json":        {gone: true},
	"refused/package.json":     {rejected: true},
	"composer.json":            {content: `{"name": "acme/widget", "require": {"php": ">=8"}}`},
	"Cargo.toml":               {content: "[workspace]\nmembers = [\"core\"]\n"},
	"core/Cargo.toml":          {content: "[package]\nname = \"widget-core\"\nversion = \"0.1.0\"\n[dependencies]\nname = \"not-this\"\n"},
	"pyproject.toml":           {content: "[build-system]\nrequires = [\"hatchling\"]\n[project]\nname = \"widget\"\n[tool.poetry]\nname = \"poetry-name\"\n"},
	"poetry/pyproject.toml":    {content: "[tool.poetry]\nname = \"widget-poetry\"\n"},
	"setup.py":                 {content: "from setuptools import setup\n\nsetup(\n    name='widget-setup',\n    version='1.0',\n)\n"},
	"dyn/setup.py":             {content: "NAME = 'x'\nsetup(name=NAME)\n"},
	"setup.cfg":                {content: "[metadata]\nname = widget-cfg\nversion = 1.0\n[options]\nname = not-this\n"},
	"go.mod":                   {content: "module example.org/widget // the module\n\ngo 1.22\n\nrequire example.org/dep v1.0.0\n"},
	"tools/go.mod":             {content: "module \"example.org/widget/tools\"\n"},
	"pom.xml":                  {content: pomScanRoot},
	"service/pom.xml":          {content: pomScanService},
	"tools/pom.xml":            {content: pomScanTools},
	"notpom/pom.xml":           {content: "<settings><groupId>g</groupId><artifactId>a</artifactId></settings>"},
	"build.gradle":             {content: "group = 'org.example'\nrootProject.name = 'widget'\n"},
	"kts/build.gradle.kts":     {content: "group = \"org.example\"\n"},
	"Gemfile":                  {content: "source 'https://rubygems.org'\ngem 'rails'\n"},
	"widget.gemspec":           {content: "Gem::Specification.new do |spec|\n  spec.name = \"widget-gem\"\nend\n"},
	"gems/Fallback.gemspec":    {content: "Gem::Specification.new do |g|\n  g.name = NAME\nend\n"},
	"mix.exs":                  {content: "defmodule Widget.MixProject do\n  def project do\n    [app: :widget]\n  end\nend\n"},
	"Package.swift":            {content: "let package = Package(name: \"Widget\")\n"},
	"pubspec.yaml":             {content: "name: widget\nversion: 1.0.0\n"},
	"conanfile.txt":            {content: "[requires]\nzlib/1.2.13\n"},
	"conan/conanfile.py":       {content: "class Widget(ConanFile):\n    name = \"widget\"\n"},
	"Project.toml":             {content: "name = \"Widget\"\nuuid = \"1234\"\n[deps]\nname = \"not-this\"\n"},
	"julia/JuliaProject.toml":  {content: "[deps]\nname = \"sectioned\"\n"},
	"DESCRIPTION":              {content: "Package: widgetr\nType: Package\nVersion: 1.0\n"},
	"r/DESCRIPTION":            {content: "Type: Package\npackage: lowercase\n"},
	"meta.yaml":                {content: "{% set name = \"widget\" %}\npackage:\n  name: {{ name|lower }}\n  version: 1.0\n"},
	"recipe/meta.yaml":         {content: "package:\n  name: \"widget-conda\"  # the recipe\nsource:\n  name: not-this\n"},
	"recipe/recipe.yaml":       {content: "context:\n  name: widget\npackage:\n  name: ${{ name }}\n"},
	"Widget.csproj":            {content: "<Project><PropertyGroup><PackageId>Example.Widget</PackageId></PropertyGroup></Project>"},
	"fs/Widget.fsproj":         {content: "<Project/>"},
	"vb/Widget.vbproj":         {content: "<Project/>"},
	"widget.cabal":             {content: "name: widget\nversion: 1.0.0\n"},
	"Widget.podspec":           {content: "Pod::Spec.new do |s|\n  s.name = 'Widget'\nend\n"},
	"README.md":                {content: "# widget\n"},
	"docs/package.json.sample": {content: `{"name":"not-a-manifest"}`},
	"upper/PACKAGE.JSON":       {content: `{"name":"upper-case-file-name"}`},
}

// recordedScanText is the scan's manifest rows as text: one line for each
// row, in the order of the paths, the three stored values quoted.
func recordedScanText(t *testing.T) string {
	t.Helper()
	manifests, complete, _, err := pomScan(t, recordedScanFiles)
	if err != nil || !complete {
		t.Fatalf("the scan of the recorded fixture: complete %v, error %v", complete, err)
	}
	lines := make([]string, 0, len(manifests))
	for _, m := range manifests {
		lines = append(lines, fmt.Sprintf("%q\t%q\t%q", m.ManifestPath, m.ManifestType, m.PackageNameDeclared))
	}
	sort.Strings(lines)
	return strings.Join(lines, "\n") + "\n"
}

// recordedScanGolden is the file the 0.30.4 scanner's rows are kept in.
const recordedScanGolden = "recorded_scan_0304.txt"

func TestAScanStoresTheNamesThe0304ScannerStored(t *testing.T) {
	want, err := os.ReadFile(filepath.Join("testdata", recordedScanGolden))
	if err != nil {
		t.Fatalf("the rows recorded from 0.30.4 are not there: %v", err)
	}
	got := recordedScanText(t)
	if got != string(want) {
		t.Errorf("the scan's manifest rows are not the ones the 0.30.4 scanner returned for this fixture.\n got:\n%s\nwant:\n%s", got, want)
	}
	// What must still be there: the recording is of a scan that named
	// manifests, left some without a name and passed over files that are
	// none. An empty recording would compare equal to an empty scan.
	rows := strings.Split(strings.TrimSpace(string(want)), "\n")
	named, unnamed := 0, 0
	for _, row := range rows {
		if strings.HasSuffix(row, "\t\"\"") {
			unnamed++
		} else {
			named++
		}
	}
	if len(rows) != len(recordedScanFiles)-2 || named < 15 || unnamed < 15 {
		t.Errorf("the recording holds %d rows, %d with a name and %d without; the fixture has %d files, two of them no manifest", len(rows), named, unnamed, len(recordedScanFiles))
	}
}
