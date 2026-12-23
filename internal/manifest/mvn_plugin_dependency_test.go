// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A plugin's own dependency that writes no version. Maven applies the
// project's dependencyManagement to the project's dependencies, never to a
// plugin's: it refuses the pom. Maven 3.10.3, the compiler plugin with a
// dependency on org.ow2.asm:asm that writes no <version>, prints
//
//	'build.plugins.plugin[org.apache.maven.plugins:maven-compiler-plugin].dependencies.dependency.version' for org.ow2.asm:asm:jar is missing.
//
// in every one of these: the pom itself manages the artifact, its parent
// does, nothing does, and the plugin's entry in pluginManagement (of the
// pom or of its parent) writes the dependency with a version. So the row
// has no version: none is given to it from dependencyManagement. It has
// no reason either, as a declaration that nothing manages has none.

const pluginDepHead = "<plugin><groupId>org.apache.maven.plugins</groupId><artifactId>maven-compiler-plugin</artifactId><version>3.16.0</version>"

// pluginWith is the compiler plugin with one dependency on asm holding inner.
func pluginWith(inner string) string {
	return pluginDepHead + edgeDeps(edgeDep("org.ow2.asm", "asm", inner)) + "</plugin>"
}

func TestAPluginsDependencyWithNoVersionIsGivenNoManagedVersion(t *testing.T) {
	asm := func(version string) string { return edgeDep("org.ow2.asm", "asm", "<version>"+version+"</version>") }
	plugins := "<build><plugins>" + pluginWith("") + "</plugins></build>"
	managedPlugin := func(version string) string {
		return "<pluginManagement><plugins>" + pluginWith("<version>"+version+"</version>") + "</plugins></pluginManagement>"
	}
	for _, c := range []struct {
		name, rootBody, appBody string
	}{
		{"the pom itself manages the artifact", "", edgeManaged(asm("9.10.1")) + plugins},
		{"the parent manages the artifact", edgeManaged(asm("9.10.1")), plugins},
		{"nothing manages the artifact", "", plugins},
		{"the parent's pluginManagement writes the dependency with a version", "<build>" + managedPlugin("9.10.1") + "</build>", plugins},
		{"the pom's own pluginManagement writes the dependency with a version", "",
			"<build>" + managedPlugin("9.10.1") + "<plugins>" + pluginWith("") + "</plugins></build>"},
		{"dependencyManagement and pluginManagement both name a version",
			edgeManaged(asm("9.0")) + "<build>" + managedPlugin("9.10.1") + "</build>", plugins},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":     edgeRoot("s1", []string{"app"}, c.rootBody),
				"app/pom.xml": edgeModule("s1", "app", c.appBody),
			})
			// The plugin's dependency under <plugins> is the last declaration
			// of asm in the pom that is no entry (where the pom's own
			// pluginManagement writes one too, that one stands before it).
			var rows []model.LibyearDep
			for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
				if d.Name == "org.ow2.asm:asm" && !d.ManagedEntry {
					rows = append(rows, d)
				}
			}
			if len(rows) == 0 {
				t.Fatalf("no row for the plugin's dependency (the fixture moved)")
			}
			row := rows[len(rows)-1]
			if row.Version != "" || row.VersionSource != "" || row.VersionReason != "" {
				t.Errorf("version %q (source %q, reason %q); Maven gives a plugin's dependency no managed version, and refuses the pom", row.Version, row.VersionSource, row.VersionReason)
			}
			if row.Requirement != "org.ow2.asm:asm:" {
				t.Errorf("requirement %q, want org.ow2.asm:asm:", row.Requirement)
			}
			if row.Type != model.ScopeBuild {
				t.Errorf("scope %q; a plugin's dependency is build tooling", row.Type)
			}
		})
	}
}

// The control: a plugin's dependency that writes its version keeps it,
// whatever the project manages. Maven, with the project managing asm at
// 9.0 and the plugin's dependency written at 9.10.1: BUILD SUCCESS, and
// the plugin's own tree has "org.ow2.asm:asm:jar:9.10.1 [runtime]".
func TestAPluginsDependencyKeepsTheVersionItWrites(t *testing.T) {
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"app"}, edgeManaged(edgeDep("org.ow2.asm", "asm", "<version>9.0</version>"))),
		"app/pom.xml": edgeModule("s1", "app", "<build><plugins>"+pluginWith("<version>9.10.1</version>")+"</plugins></build>"),
	})
	row := scopeDependency(t, root, "app/pom.xml", "org.ow2.asm:asm")
	if row.Version != "9.10.1" || row.VersionSource != "" || row.Type != model.ScopeBuild {
		t.Errorf("the plugin's dependency: %+v; want 9.10.1 as written, build scope", row)
	}
}

// What the entry is then: nothing takes its version, so in a tree read
// whole it is noted as unused, where it was taken for the plugin's
// dependency's row before.
func TestAnEntryOnlyAPluginsDependencyNamesIsUnused(t *testing.T) {
	_, res := readTree(t, nil, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"app"}, edgeManaged(edgeDep("org.ow2.asm", "asm", "<version>9.10.1</version>"))),
		"app/pom.xml": edgeModule("s1", "app", "<build><plugins>"+pluginWith("")+"</plugins></build>"),
	})
	if len(res.NotWhole) != 0 {
		t.Fatalf("the tree is not read whole: %+v (the fixture moved)", res.NotWhole)
	}
	if kept, unused := names(res.Kept), names(res.Unused); !has(unused, "pom.xml org.ow2.asm:asm@9.10.1") || !has(kept, "app/pom.xml org.ow2.asm:asm@") {
		t.Errorf("kept %v, unused %v; want the plugin's dependency kept with no version and the entry noted as unused", kept, unused)
	}
}

// A plugin ends at its own end tag, also where its configuration holds an
// element named plugin that writes an attribute: the dependency behind
// that element is the plugin's. Maven 3.10.3 says whose it is in the error
// it gives when the dependency writes no version:
// "'build.plugins.plugin[org.apache.maven.plugins:maven-jar-plugin]
// .dependencies.dependency.version' for org.dep:one:jar is missing". Read
// as the project's, it was a runtime dependency of the project.
//
// The same text in a file the tree does not decode is read by its text
// alone, and there the inner element's end tag still ends the plugin: the
// dependency is stored as the project's, at runtime scope (a known
// difference, on the side that shows a finding).
func TestAPluginEndsAtItsOwnEndTagBehindAnInnerPluginWithAnAttribute(t *testing.T) {
	pom := func(declaration, inner string) string {
		name := "svc"
		if declaration != "" {
			name = "caf\xe9"
		}
		return declaration + `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><groupId>org.example</groupId><artifactId>svc</artifactId><version>1.0</version><name>` + name + `</name><build><plugins><plugin><groupId>org.apache.maven.plugins</groupId><artifactId>maven-jar-plugin</artifactId><version>3.5.1</version><configuration>` +
			inner + `</configuration><dependencies><dependency><groupId>org.dep</groupId><artifactId>one</artifactId><version>1.0</version></dependency></dependencies></plugin></plugins></build>` +
			`<dependencies><dependency><groupId>org.dep</groupId><artifactId>own</artifactId><version>1.0</version></dependency></dependencies></project>`
	}
	const utf8, latin9 = "", `<?xml version="1.0" encoding="ISO-8859-15"?>`
	for _, c := range []struct {
		name, text string
		want       string
	}{
		{"an inner plugin with an attribute", pom(utf8, `<plugin implementation="x.Y">z</plugin>`), model.ScopeBuild},
		{"an inner plugin with an attribute, and one inside it", pom(utf8, `<plugin implementation="x.Y"><plugin>z</plugin></plugin>`), model.ScopeBuild},
		{"a plain inner plugin", pom(utf8, `<plugin>z</plugin>`), model.ScopeBuild},
		{"an inner plugin that is one empty tag with an attribute", pom(utf8, `<plugin implementation="x.Y"/>`), model.ScopeBuild},
		// Read by its text alone (the tree does not decode ISO-8859-15).
		{"read by its text alone, a plain inner plugin", pom(latin9, `<plugin>z</plugin>`), model.ScopeBuild},
		{"read by its text alone, an inner plugin with an attribute", pom(latin9, `<plugin implementation="x.Y">z</plugin>`), model.ScopeRuntime},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{"pom.xml": c.text})
			types := map[string]string{}
			for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
				types[d.Name] = d.Type
			}
			if got := types["org.dep:one"]; got != c.want {
				t.Errorf("the plugin's dependency is stored as %q, want %q", got, c.want)
			}
			// The project's own dependency, behind the plugin, is the project's.
			if got := types["org.dep:own"]; got != model.ScopeRuntime {
				t.Errorf("the project's own dependency is stored as %q, want %q", got, model.ScopeRuntime)
			}
		})
	}
}

// Where a plugin's dependency writes no version (a pom Maven refuses:
// "'build.plugins.plugin[...].dependencies.dependency.version' for g:m:jar
// is missing"), its row has no version, and a dependencyManagement entry
// for the same artifact in a pom BELOW the plugin's pom stays a row: the
// row with no version counts as a declaration a module below inherits
// (SettleMavenManaged tells a plugin's dependency from the project's by
// nothing it is given). Maven gives the plugin's dependency no entry's
// version; the entry is kept all the same, which is the side that shows a
// finding. An entry beside a plugin's dependency that writes its version
// is noted as unused, as it should be.
func TestAnEntryBelowAPluginsVersionlessDependencyStaysARow(t *testing.T) {
	plugin := func(version string) string {
		return `<build><plugins><plugin><groupId>org.x</groupId><artifactId>p</artifactId><version>1</version><dependencies>` +
			edgeDep("g", "m", version) + `</dependencies></plugin></plugins></build>`
	}
	for _, c := range []struct {
		name, version string
		kept          bool
	}{
		{"the plugin's dependency writes no version", "", true},
		{"the plugin's dependency writes its version", "<version>1</version>", false},
	} {
		_, res := readTree(t, nil, map[string]string{
			"pom.xml":     edgeRoot("s1", []string{"app"}, plugin(c.version)),
			"app/pom.xml": edgeModule("s1", "app", edgeManaged(edgeDep("g", "m", "<version>2</version>"))),
		})
		if len(res.NotWhole) != 0 {
			t.Fatalf("%s: the tree is not read whole: %+v", c.name, res.NotWhole)
		}
		kept, unused := names(res.Kept), names(res.Unused)
		if has(kept, "app/pom.xml g:m@2") != c.kept || has(unused, "app/pom.xml g:m@2") == c.kept {
			t.Errorf("%s: kept %v, unused %v; want the entry kept = %v", c.name, kept, unused, c.kept)
		}
	}
}

// Outside a plugin, a <plugin> tag that writes an attribute opens nothing,
// as before: the dependency inside it is not filed under a plugin. (Maven
// 3.10.3 refuses such a pom: "Invalid POM ...: Unknown attribute
// 'implementation' for tag 'plugin'".) Only inside a plugin that is open
// does a tag with an attribute count, for where the plugin ends.
func TestAPluginTagWithAnAttributeOpensNoPluginOfItsOwn(t *testing.T) {
	root := writeTree(t, map[string]string{"pom.xml": `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><groupId>org.example</groupId><artifactId>svc</artifactId><version>1.0</version><build><plugins><plugin implementation="x.Y"><groupId>org.x</groupId><artifactId>p</artifactId><version>1</version><dependencies><dependency><groupId>org.dep</groupId><artifactId>one</artifactId><version>1.0</version></dependency></dependencies></plugin></plugins></build></project>`})
	found := false
	for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
		if d.Name == "org.dep:one" {
			found = true
			if d.Type != model.ScopeRuntime {
				t.Errorf("the dependency is stored as %q, want %q: a tag with an attribute opens no plugin", d.Type, model.ScopeRuntime)
			}
		}
	}
	if !found {
		t.Error("no row for org.dep:one")
	}
}

// An attribute whose name has a colon (xml:space, an xsi: attribute, a
// namespace declaration xmlns:q) is not one Maven refuses: its reader
// passes over every such attribute, on any element. Maven 3.10.3 builds
// these poms and has the dependency ("s1:lib:jar:1.0 [compile]" for each
// of the three on a <dependency>), and names the dependency inside
// <plugin xml:space="preserve"> the plugin's. So a tag whose attributes
// all have a colon in their names opens its element as a plain tag does.
// An attribute with no colon is still one Maven refuses on these elements
// ("Unknown attribute 'implementation' for tag 'plugin'"), and such a tag
// opens nothing.
func TestATagWhoseAttributesAllHaveAPrefixIsAPlainOne(t *testing.T) {
	pom := func(dependencyTag, pluginTag string) string {
		return `<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><groupId>org.example</groupId><artifactId>svc</artifactId><version>1.0</version>` +
			`<build><plugins>` + pluginTag + `<groupId>org.x</groupId><artifactId>p</artifactId><version>1</version><dependencies><dependency><groupId>org.dep</groupId><artifactId>tool</artifactId><version>1.0</version></dependency></dependencies></plugin></plugins></build>` +
			`<dependencies>` + dependencyTag + `<groupId>org.dep</groupId><artifactId>own</artifactId><version>1.0</version></dependency></dependencies></project>`
	}
	for _, c := range []struct {
		name, dependencyTag, pluginTag string
		// own: the project's dependency is a row; tool: the scope of the
		// plugin's.
		own  bool
		tool string
	}{
		{"plain tags", `<dependency>`, `<plugin>`, true, model.ScopeBuild},
		{"xml:space on the dependency", `<dependency xml:space="preserve">`, `<plugin>`, true, model.ScopeBuild},
		{"a namespace declaration and an attribute of it on the dependency", `<dependency xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:nil="false">`, `<plugin>`, true, model.ScopeBuild},
		{"a namespace declaration on the dependency, in single quotes, with white space", "<dependency\n  xmlns:q = 'urn:q' >", `<plugin>`, true, model.ScopeBuild},
		{"a greater-than sign in the value", `<dependency xml:note="a>b">`, `<plugin>`, true, model.ScopeBuild},
		{"xml:space on the plugin", `<dependency>`, `<plugin xml:space="preserve">`, true, model.ScopeBuild},
		// Still no plain tag: an attribute with no colon in its name.
		{"an attribute with no prefix on the dependency", `<dependency note="x">`, `<plugin>`, false, model.ScopeBuild},
		{"one with a prefix and one with none", `<dependency xml:space="preserve" note="x">`, `<plugin>`, false, model.ScopeBuild},
		{"an attribute with no prefix on the plugin", `<dependency>`, `<plugin implementation="x.Y">`, true, model.ScopeRuntime},
		{"a default namespace on the dependency", `<dependency xmlns="urn:other">`, `<plugin>`, false, model.ScopeBuild},
	} {
		t.Run(c.name, func(t *testing.T) {
			text := pom(c.dependencyTag, c.pluginTag)
			root := writeTree(t, map[string]string{"pom.xml": text})
			types := map[string]string{}
			for _, d := range NewWalk(root, nil).Read(filepath.Join(root, "pom.xml"), Options{}).Deps {
				types[d.Name] = d.Type
			}
			if _, has := types["org.dep:own"]; has != c.own {
				t.Errorf("the project's dependency is a row = %v, want %v (rows %v)", has, c.own, types)
			}
			if got := types["org.dep:tool"]; got != c.tool {
				t.Errorf("the plugin's dependency is stored as %q, want %q", got, c.tool)
			}
			// The names are of the same elements.
			names := map[string]bool{}
			for _, n := range parsePomXML(text) {
				names[n] = true
			}
			if names["own"] != c.own || !names["tool"] {
				t.Errorf("the names are %v; want own = %v and tool", names, c.own)
			}
		})
	}
}
