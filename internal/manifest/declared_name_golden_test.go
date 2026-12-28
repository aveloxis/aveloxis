// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
)

// The declared-name readers and the manifest type table moved here in 0.30.5
// from the distribution worker's package and the GitHub client's, and the
// move must change no stored name: repo_distribution_manifest is read by the
// vulnerability scan for the repository's own packages, and a row whose name
// changes rotates into the history table. These tests hold the moved code to
// the 0.30.4 code (declared_name_v0304_test.go), answer by answer.

// declaredNameCompared counts the inputs the moved readers were compared
// with the 0.30.4 ones on, by declaredNameAs0304.
var declaredNameCompared atomic.Int64

// declaredNameAs0304 is DeclaredName, held to what the 0.30.4 reader
// answered for the same file name and content, name and pom reason both.
// Every fixture of the readers' own tests goes through it, so each of them
// is a comparison of old against new as well as of new against its
// expectation.
func declaredNameAs0304(t testing.TB, filename, content string) string {
	t.Helper()
	declaredNameCompared.Add(1)
	got, gotWhy := DeclaredNameWhy(filename, content)
	want, wantWhy := v0304ParseManifestNameWhy(filename, content)
	if got != want || gotWhy != wantWhy {
		t.Errorf("%s: the moved reader gives (%q, %q) and the 0.30.4 reader gave (%q, %q) for %s",
			filename, got, gotWhy, want, wantWhy, clipForLog(content))
	}
	if one := DeclaredName(filename, content); one != got {
		t.Errorf("%s: DeclaredName gives %q and DeclaredNameWhy %q", filename, one, got)
	}
	if IsPomManifest(filename) != v0304IsPomManifest(filename) {
		t.Errorf("%s: IsPomManifest is %v, and was %v in 0.30.4", filename, IsPomManifest(filename), v0304IsPomManifest(filename))
	}
	return got
}

// clipForLog is the head of a fixture, for a failure's line.
func clipForLog(s string) string {
	const head = 120
	if len(s) > head {
		return s[:head] + "... (cut)"
	}
	return s
}

// declaredNameFileNames are the names a content is read under: every base
// name of the type table and one name for each suffix, as written by the
// tools and in the other case, at the root and under directories, and names
// that are no manifest.
func declaredNameFileNames() []string {
	var names []string
	add := func(n string) {
		names = append(names, n, strings.ToUpper(n), "dir/"+n, "a/b/"+strings.ToUpper(n[:1])+n[1:])
	}
	for base := range v0304WellKnownManifests {
		add(base)
	}
	for _, s := range v0304SuffixManifests {
		add("widget" + s.suffix)
		add(s.suffix) // the suffix alone is a file name too
	}
	names = append(names, "README.md", "package.json.bak", "xpom.xml", "pom.xml.orig", "go.sum", "Cargo.lock", "", "/", "a/", ".gemspec/x", "x.gemspec/", "DESCRIPTION.md", "meta.yml")
	sort.Strings(names)
	return names
}

// declaredNameHostile are contents chosen for the readers' edges: every one
// is read under every name of declaredNameFileNames.
var declaredNameHostile = []string{
	"",
	" ",
	"\n",
	"\x00",
	"\xff\xfe",
	"\xef\xbb\xbf{\"name\":\"with-a-bom\"}",
	"{\"name\":\"a\\u0000b\"}",
	"{\"name\":123}",
	"{\"name\":\"first\",\"name\":\"second\"}",
	"{\"Name\":\"capital-key\"}",
	"[{\"name\":\"in-a-list\"}]",
	"{\"name\":\"" + strings.Repeat("n", 5000) + "\"}",
	"{\"name\":\"\xff\xfe not UTF-8\"}",
	"[package]\nname = \"crate\"\n",
	"[package]\r\nname = \"crlf\"\r\n",
	"[package]\nname = 'single'\n[package]\nname = \"second\"\n",
	"[package]\nname = \"\"\n",
	"[package]\nname = unquoted\n",
	"  [package]  \n  name   =   \"spaced\"  # comment\n",
	"[workspace]\nmembers = [\"a\"]\n[workspace.package]\nname = \"ws\"\n",
	"[project]\nname = \"pep621\"\n[tool.poetry]\nname = \"poetry\"\n",
	"[tool.poetry]\nname = \"poetry-only\"\n",
	"[project]\ndynamic = [\"name\"]\n[tool.poetry]\nname = \"behind-dynamic\"\n",
	"name = \"Top\"\nuuid = \"x\"\n[deps]\nname = \"dep\"\n",
	"[deps]\nname = \"sectioned\"\n",
	"from setuptools import setup\nsetup(name=\"py\", version=\"1\")\n",
	"setup(\n    version='1',\n    name = 'later',\n)\n",
	"setup(name=NAME)\n",
	"setup(packages=find_packages()) # name='in a comment'\nname = 'not-in-setup'\n",
	"setup(a=f(x), name='after-a-call')\n",
	"[metadata]\nname = cfg\nversion = 1\n",
	"[metadata]\nname=nospace\n",
	"[metadata]\nname_extra = x\nname = real\n",
	"[options]\nname = wrong-section\n",
	"module example.org/mod\n\ngo 1.22\n",
	"module \"example.org/quoted\" // comment\n",
	"// module example.org/commented\nmodule example.org/real\n",
	"module\texample.org/tab\n",
	"module (\n\texample.org/block\n)\n",
	"Package: rpkg\nVersion: 1.0\n",
	"package: lowercase\n",
	" Package: indented\n",
	"Package: with # comment\n",
	"Type: Package\nPackage:nospace\n",
	"package:\n  name: conda\n  version: 1\n",
	"package:\n  name: {{ name|lower }}\n",
	"package:\n  name: \"{{ name }}-suffix\"  # a comment\n",
	"{% set name = \"templated\" %}\npackage:\n  name: {{ name }}\n",
	"context:\n  name: outside\npackage:\n  name: ${{ name }}\n",
	"source:\n  name: wrong-block\n",
	"package:\n\tname: tabbed\n",
	"package: inline\n  name: after-inline\n",
	"Gem::Specification.new do |s|\n  s.name = 'gem'\nend\n",
	"Gem::Specification.new do |spec|\n  spec.name = \"spec-gem\"\nend\n",
	"Gem::Specification.new do |g|\n  g.name = 'other-variable'\nend\n",
	"Gem::Specification.new do |s|\n  s.name = NAME\nend\n",
	"<project><groupId>g</groupId><artifactId>a</artifactId></project>",
	"<project><parent><groupId>pg</groupId><artifactId>p</artifactId></parent><artifactId>child</artifactId></project>",
	"<project><groupId>${project.groupId}</groupId><artifactId>a</artifactId></project>",
	"<project><artifactId>a</artifactId><dependencies><dependency><groupId>other</groupId><artifactId>b</artifactId></dependency></dependencies></project>",
	"<settings><groupId>g</groupId><artifactId>a</artifactId></settings>",
	"<project><groupId>g</groupId><artifactId>a</artifactId>",
	"\xef\xbb\xbf<?xml version=\"1.0\"?><project><groupId>g</groupId><artifactId>bom</artifactId></project>",
	"\xff\xfe<\x00p\x00r\x00o\x00j\x00e\x00c\x00t\x00/\x00>\x00",
	"group = 'org.example'\nrootProject.name = 'gradle'\n",
	"name: pubspec\nversion: 1.0.0\n",
	"<Project><PropertyGroup><PackageId>Example.Widget</PackageId></PropertyGroup></Project>",
	strings.Repeat("\n", 4000) + "[package]\nname = \"after-many-lines\"\n",
	strings.Repeat("setup(", 300) + "name='nested')",
}

// Every content of the fixture corpus, under every manifest name, gets the
// name and the pom reason the 0.30.4 readers gave it. The corpus is what
// the readers' tests and the manifest readers' corpora hold: the Maven
// corpus (some four thousand poms as the tools' test builds wrote them), the
// Gradle corpus, the one-per-kind manifest corpus, the pom cases Maven was
// asked about, and the hostile contents above.
func TestTheMovedNameReadersAnswerAsThe0304Ones(t *testing.T) {
	type fixture struct{ path, content string }
	var corpus []fixture
	for _, dir := range []string{"maven_corpus", "gradle_corpus"} {
		cases := loadCorpus(t, filepath.Join("testdata", dir))
		if len(cases) == 0 {
			t.Fatalf("testdata/%s holds no case: the corpus moved, and this test compares nothing", dir)
		}
		for _, c := range cases {
			for path, content := range c.Files {
				corpus = append(corpus, fixture{path, content})
			}
		}
	}
	entries, err := os.ReadDir(filepath.Join("testdata", "manifest_corpus"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join("testdata", "manifest_corpus", e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		corpus = append(corpus, fixture{e.Name(), string(data)})
	}
	for _, c := range pomNameCases {
		corpus = append(corpus, fixture{"pom.xml", c.pom})
	}

	names := declaredNameFileNames()
	before := declaredNameCompared.Load()
	named := 0
	// Each fixture under its own path: what the worker reads it as.
	for _, f := range corpus {
		if declaredNameAs0304(t, f.path, f.content) != "" {
			named++
		}
	}
	// And each DISTINCT content under every manifest name: a pom read as a
	// package.json, a Gradle script read as a gemspec. A reader is a
	// function of the name and the text, and the corpora hold texts no
	// fixture of one kind would.
	seen := map[string]bool{}
	distinct := 0
	for _, f := range corpus {
		if seen[f.content] {
			continue
		}
		seen[f.content] = true
		distinct++
		for _, name := range names {
			declaredNameAs0304(t, name, f.content)
		}
	}
	for _, content := range declaredNameHostile {
		for _, name := range names {
			if declaredNameAs0304(t, name, content) != "" {
				named++
			}
		}
	}
	compared := declaredNameCompared.Load() - before
	t.Logf("%d fixtures (%d distinct contents), %d file names, %d hostile contents: %d comparisons, %d under their own name gave a name",
		len(corpus), distinct, len(names), len(declaredNameHostile), compared, named)
	// The denominators: a corpus that shrank to nothing compares nothing.
	if len(corpus) < 2000 || distinct < 1000 || len(names) < 100 || named < 500 {
		t.Errorf("the comparison lost its inputs: %d fixtures, %d distinct, %d names, %d named; want at least 2000, 1000, 100 and 500", len(corpus), distinct, len(names), named)
	}
}

// The type table is the 0.30.4 table, entry for entry, and the function
// answers as the 0.30.4 one for every name of the corpus and of the tables.
func TestTheMovedManifestTypeTableIsThe0304Table(t *testing.T) {
	if !reflect.DeepEqual(declaredNameManifests, v0304WellKnownManifests) {
		t.Errorf("the base-name table changed in the move:\n got %v\nwant %v", declaredNameManifests, v0304WellKnownManifests)
	}
	if len(declaredNameSuffixes) != len(v0304SuffixManifests) {
		t.Fatalf("%d suffixes, and 0.30.4 had %d", len(declaredNameSuffixes), len(v0304SuffixManifests))
	}
	for i, s := range declaredNameSuffixes {
		// In order: the first suffix that matches decides.
		if old := v0304SuffixManifests[i]; s.suffix != old.suffix || s.typ != old.typ {
			t.Errorf("suffix %d is %v, and was %v in 0.30.4", i, s, old)
		}
	}
	names := declaredNameFileNames()
	for _, dir := range []string{"maven_corpus", "gradle_corpus"} {
		for _, c := range loadCorpus(t, filepath.Join("testdata", dir)) {
			for path := range c.Files {
				names = append(names, path, filepath.Base(path))
			}
		}
	}
	typed := 0
	for _, name := range names {
		got, want := DeclaredNameManifestType(name), v0304ClassifyManifestFilename(name)
		if got != want {
			t.Errorf("%q: the type is %q, and was %q in 0.30.4", name, got, want)
		}
		if got != "" {
			typed++
		}
	}
	if len(names) < 1000 || typed < 500 {
		t.Errorf("%d names, %d with a type: the comparison lost its inputs", len(names), typed)
	}
	// Every type the list gives is one the table gives, each once.
	var want []string
	seen := map[string]bool{}
	for _, typ := range v0304WellKnownManifests {
		seen[typ] = true
	}
	for _, s := range v0304SuffixManifests {
		seen[s.typ] = true
	}
	for typ := range seen {
		want = append(want, typ)
	}
	sort.Strings(want)
	if got := DeclaredNameManifestTypes(); !reflect.DeepEqual(got, want) {
		t.Errorf("the types listed are %v; the table gives %v", got, want)
	}
}

// Which names have a reader of their declared name: the 0.30.4 dispatch had
// an arm for these and for no other (read from its switch), and
// HasDeclaredNameReader says so for every name of the type table. A name
// with a reader gives a name for some content, by the old code and the new;
// a name without one gives none for any content of the corpus above.
func TestWhichManifestsHaveANameReader(t *testing.T) {
	sample := map[string]string{
		"package.json":      `{"name":"n"}`,
		"composer.json":     `{"name":"v/n"}`,
		"cargo.toml":        "[package]\nname = \"n\"\n",
		"pyproject.toml":    "[project]\nname = \"n\"\n",
		"setup.py":          "setup(name='n')\n",
		"setup.cfg":         "[metadata]\nname = n\n",
		"go.mod":            "module example.org/n\n",
		"project.toml":      "name = \"n\"\n",
		"juliaproject.toml": "name = \"n\"\n",
		"description":       "Package: n\n",
		"meta.yaml":         "package:\n  name: n\n",
		"recipe.yaml":       "package:\n  name: n\n",
		"pom.xml":           "<project><groupId>g</groupId><artifactId>n</artifactId></project>",
		"widget.gemspec":    "",
	}
	bases := []string{"widget.gemspec", "widget.csproj", "widget.fsproj", "widget.vbproj", "widget.cabal", "widget.podspec"}
	for base := range v0304WellKnownManifests {
		bases = append(bases, base)
	}
	with, without := 0, 0
	for _, base := range bases {
		content, has := sample[base]
		for _, name := range []string{base, strings.ToUpper(base), "sub/dir/" + base} {
			if got := HasDeclaredNameReader(name); got != has {
				t.Errorf("%s: HasDeclaredNameReader is %v; the 0.30.4 dispatch %s", name, got, map[bool]string{true: "had an arm for it", false: "had none"}[has])
			}
		}
		if !has {
			without++
			for _, hostile := range declaredNameHostile {
				if got := v0304ParseManifestName(base, hostile); got != "" {
					t.Errorf("%s is listed here as a name with no reader, and the 0.30.4 reader gave %q for a content", base, got)
				}
			}
			continue
		}
		with++
		if base == "widget.gemspec" {
			content = "Gem::Specification.new { |s| s.name = 'n' }"
		}
		if old, moved := v0304ParseManifestName(base, content), DeclaredName(base, content); old == "" || moved != old {
			t.Errorf("%s: a name with a reader gives %q by the moved code and %q by the 0.30.4 code; want one name from both", base, moved, old)
		}
	}
	if with != len(sample) || without != len(bases)-len(sample) || without < 10 {
		t.Errorf("%d names with a reader and %d without; the sample holds %d", with, without, len(sample))
	}
	// A file that is no manifest has no reader.
	for _, name := range []string{"README.md", "", "pom.xml.bak", "gemspec"} {
		if HasDeclaredNameReader(name) {
			t.Errorf("%q has a name reader, and is no manifest", name)
		}
	}
}
