// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The .NET manifests are XML: a project file (.csproj, .fsproj, .vbproj),
// Directory.Packages.props and packages.config. An element written inside a
// CDATA section is character data, and one inside a processing instruction
// is the instruction's text: neither is an item of the project. MSBuild was
// not asked (there is no dotnet on the machine these tests were written
// on); the expectations are XML's own rule, which every XML reader keeps.

// dotnetNames are the names the five readers of the .NET manifests give
// for one text read as the kind of file named: the name inventory's and
// the version reader's, each sorted.
func dotnetNames(t *testing.T, kind, content string) (names, versions []string) {
	t.Helper()
	var deps []model.LibyearDep
	var err error
	switch kind {
	case "project":
		names = dotnetProjectNames(content)
		deps = dotnetProjectVersions(content)
	case "props":
		names, err = parseDirectoryPackagesProps(content)
		deps = parseDirectoryPackagesPropsVersions(content)
	case "packages.config":
		names = parseNuGetPackagesConfig(content)
		deps = parseNuGetPackagesConfigVersions(content)
	default:
		t.Fatalf("no reader for a %s", kind)
	}
	if err != nil {
		t.Fatalf("%s: %v", kind, err)
	}
	names = append([]string{}, names...)
	versions = []string{}
	for _, d := range deps {
		versions = append(versions, d.Name+"@"+d.Version)
	}
	sort.Strings(names)
	sort.Strings(versions)
	return names, versions
}

// dotnetItem is one declaration of a package as each kind of file writes
// it.
func dotnetItem(kind, name, version string) string {
	switch kind {
	case "project":
		return `<PackageReference Include="` + name + `" Version="` + version + `" />`
	case "props":
		return `<PackageVersion Include="` + name + `" Version="` + version + `" />`
	}
	return `<package id="` + name + `" version="` + version + `" />`
}

// What stands inside a CDATA section or a processing instruction is no
// item. The readers knew a comment and neither of these: a snippet of a
// project file kept in a section (a description, a note for the reader)
// was read as the project's own references.
func TestTheDotNetReadersReadNoItemOutOfASectionOrAnInstruction(t *testing.T) {
	for _, kind := range []string{"project", "props", "packages.config"} {
		live, other := dotnetItem(kind, "Live", "1.0"), dotnetItem(kind, "Other", "9.9")
		for _, c := range []struct {
			what, text string
			want       []string
		}{
			{"an item, and one in a section on lines of its own",
				"<Project>\n<ItemGroup>\n" + live + "\n</ItemGroup>\n<Note><![CDATA[\n" + other + "\n]]></Note>\n</Project>\n",
				[]string{"Live@1.0"}},
			{"an item, and one in a section on one line",
				"<Project>\n<ItemGroup>\n" + live + "\n</ItemGroup>\n<Note><![CDATA[ " + other + " ]]></Note>\n</Project>\n",
				[]string{"Live@1.0"}},
			{"a section with an item, then a real one on the same line",
				"<Project><Note><![CDATA[ " + other + " ]]></Note>\n<ItemGroup>" + live + "</ItemGroup></Project>\n",
				[]string{"Live@1.0"}},
			{"an item in an instruction",
				"<Project>\n<?note\n" + other + "\n?>\n<ItemGroup>\n" + live + "\n</ItemGroup>\n</Project>\n",
				[]string{"Live@1.0"}},
			{"an item commented out inside a section",
				"<Project>\n<ItemGroup>\n" + live + "\n</ItemGroup>\n<Note><![CDATA[\n<!-- " + other + " -->\n]]></Note>\n</Project>\n",
				[]string{"Live@1.0"}},
			{"a comment's opener in a section, an item, then a comment",
				"<Project>\n<Note><![CDATA[ <!-- ]]></Note>\n<ItemGroup>\n" + live + "\n</ItemGroup>\n<!-- x -->\n</Project>\n",
				[]string{"Live@1.0"}},
			{"a comment's opener in an instruction, an item, then a comment",
				"<Project>\n<?note <!-- ?>\n<ItemGroup>\n" + live + "\n</ItemGroup>\n<!-- x -->\n</Project>\n",
				[]string{"Live@1.0"}},
			{"only a section",
				"<Project>\n<Note><![CDATA[\n" + other + "\n]]></Note>\n</Project>\n",
				[]string{}},
			// A section or an instruction that never ends is none: its
			// opener is text, and the items behind it are read, as before.
			{"the opener of a section that never ends, then an item",
				"<Project>\n<Note><![CDATA[ x</Note>\n<ItemGroup>\n" + live + "\n</ItemGroup>\n</Project>\n",
				[]string{"Live@1.0"}},
			{"the opener of an instruction that never ends, then an item",
				"<Project>\n<?note x\n<ItemGroup>\n" + live + "\n</ItemGroup>\n</Project>\n",
				[]string{"Live@1.0"}},
			// The document's own declaration is an instruction, and the
			// items behind it are read.
			{"the declaration of the document, then two items",
				"<?xml version=\"1.0\" encoding=\"utf-8\"?>\n<Project>\n<ItemGroup>\n" + live + "\n" + other + "\n</ItemGroup>\n</Project>\n",
				[]string{"Live@1.0", "Other@9.9"}},
		} {
			names, versions := dotnetNames(t, kind, c.text)
			wantNames := []string{}
			for _, v := range c.want {
				wantNames = append(wantNames, strings.SplitN(v, "@", 2)[0])
			}
			if !reflect.DeepEqual(names, wantNames) || !reflect.DeepEqual(versions, c.want) {
				t.Errorf("%s, %s: names %q, versions %q; want %q", kind, c.what, names, versions, c.want)
			}
		}
	}
}

// A section between two parts of a line joins nothing: what stood on both
// sides of it is not read as one tag.
func TestASectionTakenOutOfADotNetManifestJoinsNoTag(t *testing.T) {
	for kind, text := range map[string]string{
		"project":         "<Project>\n<Package<![CDATA[x]]>Reference Include=\"Joined\" Version=\"1.0\" />\n</Project>\n",
		"props":           "<Project>\n<Package<![CDATA[x]]>Version Include=\"Joined\" Version=\"1.0\" />\n</Project>\n",
		"packages.config": "<packages>\n<pack<![CDATA[x]]>age id=\"Joined\" version=\"1.0\" />\n</packages>\n",
	} {
		if names, versions := dotnetNames(t, kind, text); len(names) != 0 || len(versions) != 0 {
			t.Errorf("%s: names %q, versions %q; want none", kind, names, versions)
		}
	}
}

// The text handed to the .NET readers is made in one pass, inside the
// deadline, whatever markup in it does not end.
func TestTheDotNetReadersReadAHostileDocumentOnce(t *testing.T) {
	const size = pomHostileSize
	const item = `<PackageReference Include="Live" Version="1.0" />`
	for _, c := range []struct {
		what, doc string
		names     int
	}{
		{"sections, each with an item, then an item", strings.Repeat("<![CDATA["+item+"]]>", size/(12+len(item))) + "\n" + item, 1},
		{"instructions, each with an item, then an item", strings.Repeat("<?n "+item+"?>", size/(6+len(item))) + "\n" + item, 1},
		{"openers of sections that never end, then an item", strings.Repeat("<![CDATA[", size/9) + "\n" + item, 1},
		{"openers of instructions that never end, then an item", strings.Repeat("<?n ", size/4) + "\n" + item, 1},
		{"opening brackets, then an item", strings.Repeat("<", size) + "\n" + item, 1},
	} {
		start := time.Now()
		names := dotnetProjectNames(c.doc)
		// The time is judged only without the race detector
		// (pomHostileDeadline says why and where).
		if took := time.Since(start); !raceEnabled && took > pomHostileDeadline {
			t.Errorf("%s: %v for %d bytes, more than %v", c.what, took, len(c.doc), pomHostileDeadline)
		}
		if len(names) != c.names {
			t.Errorf("%s: %d names, want %d", c.what, len(names), c.names)
		}
	}
}
