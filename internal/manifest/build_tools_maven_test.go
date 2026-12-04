// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"encoding/xml"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// The Maven half of the build-tool harness (build_tools_harness_test.go).
//
// Maven's answer is its effective model: `help:effective-pom` prints, for
// every module of the build, the model after inheritance, profile
// activation, interpolation and dependencyManagement, and needs none of the
// dependencies themselves, so a generated tree may name artifacts that do
// not exist. A parent or a BOM that is not in the tree WOULD be fetched, so
// every case keeps both in its tree.

// mavenHelpGoal is the goal, with the plugin's version written out: a bare
// `help:effective-pom` asks Maven Central which version is the latest at
// every run, and the answer would change under the harness.
const mavenHelpGoal = "org.apache.maven.plugins:maven-help-plugin:3.6.0:effective-pom"

// mavenEmptySettings is the settings file Maven is given in place of the
// user's own.
const mavenEmptySettings = `<settings xmlns="http://maven.apache.org/SETTINGS/1.0.0"/>` + "\n"

// The pieces a case's poms are written with.

func hPom(parts ...string) string {
	return "<project><modelVersion>4.0.0</modelVersion>" + strings.Join(parts, "") + "</project>\n"
}

// hID is the coordinates of a pom of group t at version 1.
func hID(artifact string) string {
	return "<groupId>t</groupId><artifactId>" + artifact + "</artifactId><version>1</version>"
}

// hRoot is a pom that other poms are modules or children of.
func hRoot(artifact string, parts ...string) string {
	return hPom(hID(artifact), "<packaging>pom</packaging>", strings.Join(parts, ""))
}

// hChild is a pom whose parent is t:<parent>:1; relativePath "" is Maven's
// default (../pom.xml).
func hChild(parent, relativePath, artifact string, parts ...string) string {
	p := "<parent>" + hID(parent)
	if relativePath != "" {
		p += "<relativePath>" + relativePath + "</relativePath>"
	}
	return hPom(p+"</parent>", "<artifactId>"+artifact+"</artifactId>", strings.Join(parts, ""))
}

func hModules(modules ...string) string {
	s := "<modules>"
	for _, m := range modules {
		s += "<module>" + m + "</module>"
	}
	return s + "</modules>"
}

// hProps takes names and values in turn.
func hProps(pairs ...string) string {
	s := "<properties>"
	for i := 0; i+1 < len(pairs); i += 2 {
		s += "<" + pairs[i] + ">" + pairs[i+1] + "</" + pairs[i] + ">"
	}
	return s + "</properties>"
}

func hManaged(entries ...string) string {
	return "<dependencyManagement><dependencies>" + strings.Join(entries, "") + "</dependencies></dependencyManagement>"
}

func hDeps(entries ...string) string {
	return "<dependencies>" + strings.Join(entries, "") + "</dependencies>"
}

func hProfiles(profiles ...string) string {
	return "<profiles>" + strings.Join(profiles, "") + "</profiles>"
}

// hProfile is one profile; activation is the content of its <activation>,
// "" for a profile with none.
func hProfile(id, activation string, parts ...string) string {
	s := "<profile><id>" + id + "</id>"
	if activation != "" {
		s += "<activation>" + activation + "</activation>"
	}
	return s + strings.Join(parts, "") + "</profile>"
}

// The activations the cases use. Each is the same on every machine that
// can run Maven at all: a JDK of 1.8 or later, a file of the tree, a
// property no build of the harness sets. (An <os> activation's truth is the
// machine's; the one case that has one names a family no machine is of.)
const (
	hByDefault = "<activeByDefault>true</activeByDefault>"
	hByJDK     = "<jdk>[1.8,)</jdk>"
	// hByMachine is a <jdk> activator that holds on some JDK that runs Maven
	// and not on another: a profile whose state is the building machine's
	// (the one of hByJDK holds on every such JDK, and is decided on since
	// review 15a, F8).
	hByMachine       = "<jdk>[17,)</jdk>"
	hByFileExists    = "<file><exists>pom.xml</exists></file>"
	hByFileMissing   = "<file><missing>no-such-file.txt</missing></file>"
	hByPropertyUnset = "<property><name>!aveloxis.harness.unset</name></property>"
	hByPropertySet   = "<property><name>aveloxis.harness.unset</name></property>"
)

// hManagedTree is the tree most profile cases vary: a root that sets
// lib.version to 1.2.3 and manages g:m at ${lib.version}, with whatever
// the case adds to it, and a module app that declares g:m with no version.
func hManagedTree(rootExtra ...string) map[string]string {
	return map[string]string{
		"pom.xml": hRoot("root", hModules("app"), hProps("lib.version", "1.2.3"), hManaged(r4dep("g", "m", "${lib.version}")),
			strings.Join(rootExtra, "")),
		"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
	}
}

// hBom is an in-tree BOM t:bom:1 that manages g:b.
func hBom(parts ...string) string {
	return hRoot("bom", strings.Join(parts, ""))
}

// hFile is a <file> activation: element is exists or missing.
func hFile(element, path string) string {
	return "<file><" + element + ">" + path + "</" + element + "></file>"
}

// hProperty is a <property> activation; value "" writes no <value>.
func hProperty(name, value string) string {
	s := "<property><name>" + name + "</name>"
	if value != "" {
		s += "<value>" + value + "</value>"
	}
	return s + "</property>"
}

// hWith is a tree with more files in it.
func hWith(files map[string]string, pairs ...string) map[string]string {
	for i := 0; i+1 < len(pairs); i += 2 {
		files[pairs[i]] = pairs[i+1]
	}
	return files
}

// hTyped is a dependency, or a managed entry, of group g and artifact m
// with a type, a classifier and a version, each left out when "".
func hTyped(typ, classifier, version string) string {
	s := "<dependency><groupId>g</groupId><artifactId>m</artifactId>"
	for _, part := range [][2]string{{"version", version}, {"type", typ}, {"classifier", classifier}} {
		if part[1] != "" {
			s += "<" + part[0] + ">" + part[1] + "</" + part[0] + ">"
		}
	}
	return s + "</dependency>"
}

// hFileProfile is hManagedTree whose root has one profile, f, that the
// given <file> activation activates and that sets lib.version to 9.9.9.
func hFileProfile(element, path string) map[string]string {
	return hManagedTree(hProfiles(hProfile("f", hFile(element, path), hNineSet)))
}

// hUnset is a property no build of the harness sets.
const hUnset = "aveloxis.harness.unset"

var (
	hAppM    = []toolSubject{{manifest: "app/pom.xml", module: "app", dep: "g:m"}}
	hAppB    = []toolSubject{{manifest: "app/pom.xml", module: "app", dep: "g:b"}}
	hNineSet = hProps("lib.version", "9.9.9")
)

// mavenToolCases are the generated Maven trees. The first group are shapes
// the reader has claimed since 0.29.178, there so that the harness is seen
// to pass; the rest are one rule each.
func mavenToolCases() []toolCase {
	return []toolCase{
		// Shapes the reader claims.
		{name: "a parent's property in the child's own version",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app"), hProps("lib.version", "1.2.3")),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", "${lib.version}"))),
			}, subjects: hAppM},
		{name: "a parent's dependencyManagement", files: hManagedTree(), subjects: hAppM},
		{name: "an in-tree BOM import",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app", "bom"), hManaged(r4import("t", "bom", "1"))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
				"bom/pom.xml": hBom(hManaged(r4dep("g", "b", "7.0"))),
			}, subjects: hAppB},
		{name: "a child overrides a parent's property",
			files: map[string]string{
				"pom.xml":     hManagedTree()["pom.xml"],
				"app/pom.xml": hChild("root", "", "app", hProps("lib.version", "4.5.6"), hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},
		{name: "nothing manages the dependency",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app")),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},
		{name: "a BOM's entries take the BOM's own properties, not the importer's",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app", "bom"), hProps("b.version", "8.0"), hManaged(r4import("t", "bom", "1"))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
				"bom/pom.xml": hBom(hProps("b.version", "7.0"), hManaged(r4dep("g", "b", "${b.version}"))),
			}, subjects: hAppB},
		{name: "the project's own version as a dependency's",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app")),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", "${project.version}"))),
			}, subjects: hAppM},
		{name: "a parent at a relativePath",
			files: map[string]string{
				"pom.xml":        hRoot("agg", hModules("app", "build")),
				"build/pom.xml":  hRoot("root", hProps("lib.version", "1.2.3"), hManaged(r4dep("g", "m", "${lib.version}"))),
				"app/pom.xml":    hChild("root", "../build/pom.xml", "app", hDeps(r4dep("g", "m", ""))),
				"unused/pom.xml": hRoot("root", hManaged(r4dep("g", "m", "0.0.1"))),
			}, subjects: hAppM},
		{name: "a child's dependencyManagement over its parent's",
			files: map[string]string{
				"pom.xml":     hManagedTree()["pom.xml"],
				"app/pom.xml": hChild("root", "", "app", hManaged(r4dep("g", "m", "3.0")), hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},
		{name: "a default profile sets a property",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet))), subjects: hAppM},
		{name: "a profile nothing activates sets a property",
			files: hManagedTree(hProfiles(hProfile("p", hByPropertySet, hNineSet))), subjects: hAppM},
		{name: "a default profile beside a profile nothing activates",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet), hProfile("p", hByPropertySet))), subjects: hAppM},
		{name: "a default profile manages a dependency the pom manages",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hManaged(r4dep("g", "m", "9.9.9"))))), subjects: hAppM},

		// A default profile is switched OFF when another profile of the
		// same pom is active.
		{name: "a default profile beside a profile the JDK activates",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet), hProfile("j", hByJDK))), subjects: hAppM},
		{name: "a default profile beside a profile a file activates",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet), hProfile("f", hByFileExists))), subjects: hAppM},
		{name: "a default profile beside a profile a missing file activates",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet), hProfile("f", hByFileMissing))), subjects: hAppM},
		{name: "a default profile beside a profile !property activates",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet), hProfile("n", hByPropertyUnset))), subjects: hAppM},
		{name: "a default profile that is switched off declares the dependency with a version",
			files: map[string]string{
				"pom.xml": hRoot("app", hManaged(r4dep("g", "m", "1.2.3")), hDeps(r4dep("g", "m", "")),
					hProfiles(hProfile("d", hByDefault, hDeps(r4dep("g", "m", "2.0"))), hProfile("j", hByJDK))),
			}, subjects: []toolSubject{{manifest: "pom.xml", module: "app", dep: "g:m"}}},
		{name: "a parent's default profile and a child's active profile",
			files: map[string]string{
				"pom.xml":     hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet)))["pom.xml"],
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", "")), hProfiles(hProfile("f", hByFileExists))),
			}, subjects: hAppM},

		// A profile that IS active in the default build without being
		// active by default.
		{name: "a profile !property activates sets a property",
			files: hManagedTree(hProfiles(hProfile("n", hByPropertyUnset, hNineSet))), subjects: hAppM},
		{name: "a profile the JDK activates sets a property",
			files: hManagedTree(hProfiles(hProfile("j", hByJDK, hNineSet))), subjects: hAppM},
		{name: "a profile a file activates sets a property",
			files: hManagedTree(hProfiles(hProfile("f", hByFileExists, hNineSet))), subjects: hAppM},
		{name: "two default profiles set one property",
			files: hManagedTree(hProfiles(hProfile("d1", hByDefault, hProps("lib.version", "8.8.8")), hProfile("d2", hByDefault, hNineSet))), subjects: hAppM},

		// What a default profile holds besides properties.
		{name: "a default profile's modules hold the imported BOM",
			files: map[string]string{
				"pom.xml": hRoot("root", hModules("app"), hManaged(r4import("t", "bom", "1")),
					hProfiles(hProfile("d", hByDefault, hModules("bom")))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
				"bom/pom.xml": hBom(hManaged(r4dep("g", "b", "7.0"))),
			}, subjects: hAppB},
		{name: "a default profile imports an in-tree BOM",
			files: map[string]string{
				"pom.xml": hRoot("root", hModules("app", "bom"),
					hProfiles(hProfile("d", hByDefault, hManaged(r4import("t", "bom", "1"))))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
				"bom/pom.xml": hBom(hManaged(r4dep("g", "b", "7.0"))),
			}, subjects: hAppB},
		{name: "the pom and a default profile both declare a version",
			files: map[string]string{
				"pom.xml": hRoot("app", hDeps(r4dep("g", "m", "1.0")),
					hProfiles(hProfile("d", hByDefault, hDeps(r4dep("g", "m", "2.0"))))),
			}, subjects: []toolSubject{{manifest: "pom.xml", module: "app", dep: "g:m"}}},
		{name: "a default profile declares a version for a dependency the pom leaves to management",
			files: map[string]string{
				"pom.xml": hRoot("app", hManaged(r4dep("g", "m", "1.2.3")), hDeps(r4dep("g", "m", "")),
					hProfiles(hProfile("d", hByDefault, hDeps(r4dep("g", "m", "2.0"))))),
			}, subjects: []toolSubject{{manifest: "pom.xml", module: "app", dep: "g:m"}}},
		{name: "a parent's default profile declares a version; the child declares the dependency with none",
			files: map[string]string{
				"pom.xml": hRoot("root", hModules("app"), hManaged(r4dep("g", "m", "1.2.3")),
					hProfiles(hProfile("d", hByDefault, hDeps(r4dep("g", "m", "2.0"))))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},

		// A pom that is not named pom.xml.
		{name: "a module's pom is not named pom.xml: the imported BOM",
			files: map[string]string{
				"pom.xml":         hRoot("root", hModules("app", "bom/bom-pom.xml"), hManaged(r4import("t", "bom", "1"))),
				"app/pom.xml":     hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
				"bom/bom-pom.xml": hBom(hManaged(r4dep("g", "b", "7.0"))),
			}, subjects: hAppB},
		{name: "a module's pom is not named pom.xml: its own dependencies",
			files: map[string]string{
				"pom.xml":             hRoot("root", hModules("svc/service-pom.xml"), hManaged(r4dep("g", "m", "1.2.3"))),
				"svc/service-pom.xml": hChild("root", "", "svc", hDeps(r4dep("g", "m", ""))),
			}, subjects: []toolSubject{{manifest: "svc/service-pom.xml", module: "svc", dep: "g:m"}}},
		{name: "a parent's pom is not named pom.xml",
			files: map[string]string{
				"pom.xml":        hRoot("agg", hModules("app", "parent-pom.xml")),
				"parent-pom.xml": hRoot("root", hManaged(r4dep("g", "m", "1.2.3"))),
				"app/pom.xml":    hChild("root", "../parent-pom.xml", "app", hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},

		// Rules of inheritance and of management.
		{name: "a parent found in the build, its relativePath empty",
			files: map[string]string{
				"pom.xml":        hRoot("agg", hModules("app", "parent")),
				"parent/pom.xml": hRoot("root", hManaged(r4dep("g", "m", "1.2.3"))),
				"app/pom.xml":    hPom("<parent>"+hID("root")+"<relativePath/></parent>", "<artifactId>app</artifactId>", hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},
		{name: "a property through a property the child overrides",
			files: map[string]string{
				"pom.xml": hRoot("root", hModules("app"), hProps("base.version", "1.2.3", "lib.version", "${base.version}"),
					hManaged(r4dep("g", "m", "${lib.version}"))),
				"app/pom.xml": hChild("root", "", "app", hProps("base.version", "4.5.6"), hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},
		{name: "a parent manages at ${project.version}; the child has its own version",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app"), hManaged(r4dep("g", "m", "${project.version}"))),
				"app/pom.xml": hChild("root", "", "app", "<version>2</version>", hDeps(r4dep("g", "m", ""), r4dep("g", "p", "${project.parent.version}"))),
			}, subjects: []toolSubject{hAppM[0], {manifest: "app/pom.xml", module: "app", dep: "g:p"}}},
		{name: "the build's version is ${revision}",
			files: map[string]string{
				"pom.xml": hPom("<groupId>t</groupId><artifactId>root</artifactId><version>${revision}</version><packaging>pom</packaging>",
					hModules("app"), hProps("revision", "5"), hManaged(r4dep("g", "m", "${project.version}"))),
				"app/pom.xml": hPom("<parent><groupId>t</groupId><artifactId>root</artifactId><version>${revision}</version></parent>",
					"<artifactId>app</artifactId>", hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},
		{name: "two BOMs manage one dependency",
			files: map[string]string{
				"pom.xml":      hRoot("root", hModules("app", "bom", "bom2"), hManaged(r4import("t", "bom", "1"), r4import("t", "bom2", "1"))),
				"app/pom.xml":  hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
				"bom/pom.xml":  hBom(hManaged(r4dep("g", "b", "7.0"))),
				"bom2/pom.xml": hRoot("bom2", hManaged(r4dep("g", "b", "8.0"))),
			}, subjects: hAppB},
		{name: "the pom's own entry over an imported BOM's, whatever the order",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app", "bom"), hManaged(r4import("t", "bom", "1"), r4dep("g", "b", "6.0"))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "b", ""))),
				"bom/pom.xml": hBom(hManaged(r4dep("g", "b", "7.0"))),
			}, subjects: hAppB},
		{name: "a managed jar does not manage the test-jar",
			files: map[string]string{
				"pom.xml": hRoot("root", hModules("app"), hManaged(r4dep("g", "m", "1.2.3"))),
				"app/pom.xml": hChild("root", "", "app",
					hDeps("<dependency><groupId>g</groupId><artifactId>m</artifactId><type>test-jar</type></dependency>")),
			}, subjects: hAppM},
		{name: "a profile a property's value activates, the property not set",
			files: hManagedTree(hProfiles(hProfile("v", "<property><name>aveloxis.harness.unset</name><value>!off</value></property>", hNineSet))), subjects: hAppM},

		// 0.29.277: the rules of activation, each as Maven was seen to
		// follow it. Where a <file> is looked for: in the directory of the
		// pom BEING BUILT, for a parent's profile too.
		{name: "a parent's profile, activated by a file only the module has",
			files: hWith(hFileProfile("exists", "marker.txt"), "app/marker.txt", "x"), subjects: hAppM},
		{name: "a parent's profile, activated by a file only the parent's directory has",
			files: hWith(hFileProfile("exists", "marker.txt"), "marker.txt", "x"), subjects: hAppM},
		{name: "a parent's profile, activated by a file missing from the module that the parent has",
			files: hWith(hFileProfile("missing", "marker.txt"), "marker.txt", "x"), subjects: hAppM},
		{name: "a file activation written with ${basedir}",
			files: hWith(hFileProfile("exists", "${basedir}/marker.txt"), "app/marker.txt", "x"), subjects: hAppM},
		{name: "a file activation written with ${project.basedir}",
			files: hWith(hFileProfile("exists", "${project.basedir}/marker.txt"), "app/marker.txt", "x"), subjects: hAppM},
		{name: "a file activation written with ${project.basedir} and no separator after it",
			files: hWith(hFileProfile("exists", "${project.basedir}src/keep.txt"), "app/src/keep.txt", "x"), subjects: hAppM},
		{name: "a file activation written with ${pom.basedir}, which Maven does not read",
			files: hWith(hFileProfile("exists", "${pom.basedir}/src/keep.txt"), "app/src/keep.txt", "x"), subjects: hAppM},
		{name: "a file activation that names a directory",
			files: hWith(hFileProfile("exists", "src"), "app/src/keep.txt", "x"), subjects: hAppM},
		{name: "a file activation written with a backslash",
			files: hWith(hFileProfile("exists", "src\\keep.txt"), "app/src/keep.txt", "x"), subjects: hAppM},
		{name: "a file activation that goes up and comes back into the tree",
			files: hFileProfile("exists", "../app/pom.xml"), subjects: hAppM},
		{name: "a file activation with exists and missing: exists is the one asked",
			files: hManagedTree(hProfiles(hProfile("f", "<file><exists>pom.xml</exists><missing>pom.xml</missing></file>", hNineSet))), subjects: hAppM},
		{name: "a file activation with exists and missing: missing is not asked",
			files: hManagedTree(hProfiles(hProfile("f", "<file><exists>nope.txt</exists><missing>nope.txt</missing></file>", hNineSet))), subjects: hAppM},
		{name: "a file activation with an empty path",
			files: hFileProfile("exists", ""), subjects: hAppM},
		{name: "a file activation written with a property nothing sets",
			files: hFileProfile("missing", "${no.such.thing}/keep.txt"), subjects: hAppM},
		{name: "a file activation written with a property of the pom",
			files: hWith(map[string]string{
				"pom.xml": hRoot("root", hModules("app"), hProps("lib.version", "1.2.3", "where", "src"), hManaged(r4dep("g", "m", "${lib.version}")),
					hProfiles(hProfile("f", hFile("exists", "${where}/keep.txt"), hNineSet))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
			}, "app/src/keep.txt", "x"), subjects: hAppM},

		// A <property> activation, in a build that is given no property.
		{name: "a property activation: !name with a value",
			files: hManagedTree(hProfiles(hProfile("p", hProperty("!"+hUnset, "v"), hNineSet))), subjects: hAppM},
		{name: "a property activation: !name with a !value",
			files: hManagedTree(hProfiles(hProfile("p", hProperty("!"+hUnset, "!v"), hNineSet))), subjects: hAppM},
		{name: "a property activation: a name with a value",
			files: hManagedTree(hProfiles(hProfile("p", hProperty(hUnset, "v"), hNineSet))), subjects: hAppM},
		{name: "a property activation: a property the pom itself sets does not count",
			files: map[string]string{
				"pom.xml": hRoot("root", hModules("app"), hProps("lib.version", "1.2.3", "flag", "true"), hManaged(r4dep("g", "m", "${lib.version}")),
					hProfiles(hProfile("p", hProperty("flag", ""), hNineSet))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},
		{name: "a property activation: a property the JVM sets",
			files: hManagedTree(hProfiles(hProfile("p", hProperty("java.version", ""), hNineSet))), subjects: hAppM},
		{name: "an os activation that no machine meets",
			files: hManagedTree(hProfiles(hProfile("o", "<os><family>no-such-os</family></os>", hNineSet))), subjects: hAppM},

		// Several activators, and several profiles.
		{name: "two activators, one of which does not hold",
			files: hManagedTree(hProfiles(hProfile("f", hByFileExists+hByPropertySet, hNineSet))), subjects: hAppM},
		{name: "two activators that both hold",
			files: hManagedTree(hProfiles(hProfile("f", hByFileExists+hByPropertyUnset, hNineSet))), subjects: hAppM},
		{name: "an empty activation element activates nothing and switches nothing off",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet), "<profile><id>e</id><activation></activation></profile>")), subjects: hAppM},
		{name: "a default profile whose own activator does not hold is still on by default",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault+hByPropertySet, hNineSet))), subjects: hAppM},
		{name: "a default profile whose own activator holds switches the other default off",
			files: hManagedTree(hProfiles(hProfile("d1", hByDefault+hByFileMissing, hProps("other", "1")), hProfile("d2", hByDefault, hNineSet))), subjects: hAppM},
		{name: "a switched-off default profile's managed entry is not applied",
			files: hManagedTree(hProfiles(hProfile("d", hByDefault, hManaged(r4dep("g", "m", "9.9.9"))), hProfile("f", hByFileExists))), subjects: hAppM},
		{name: "two active profiles set one property: the later one's stands",
			files: hManagedTree(hProfiles(hProfile("f1", hByFileExists, hProps("lib.version", "8.8.8")), hProfile("f2", hByPropertyUnset, hNineSet))), subjects: hAppM},
		{name: "a child's active profile sets a property over the parent's default profile's",
			files: map[string]string{
				"pom.xml":     hManagedTree(hProfiles(hProfile("d", hByDefault, hNineSet)))["pom.xml"],
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", "")), hProfiles(hProfile("f", hByFileExists, hProps("lib.version", "7.7.7")))),
			}, subjects: hAppM},
		{name: "the pom and a profile a file activates both declare a version",
			files: map[string]string{
				"pom.xml": hRoot("app", hDeps(r4dep("g", "m", "1.0")),
					hProfiles(hProfile("f", hByFileExists, hDeps(r4dep("g", "m", "2.0"))))),
			}, subjects: []toolSubject{{manifest: "pom.xml", module: "app", dep: "g:m"}}},

		// dependencyManagement is keyed by type and classifier too.
		{name: "a managed test-jar manages the test-jar",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app"), hManaged(hTyped("test-jar", "", "1.2.3"))),
				"app/pom.xml": hChild("root", "", "app", hDeps(hTyped("test-jar", "", ""))),
			}, subjects: hAppM},
		{name: "a managed test-jar does not manage the jar",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app"), hManaged(hTyped("test-jar", "", "1.2.3"))),
				"app/pom.xml": hChild("root", "", "app", hDeps(r4dep("g", "m", ""))),
			}, subjects: hAppM},
		{name: "a managed jar does not manage a dependency with a classifier",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app"), hManaged(r4dep("g", "m", "1.2.3"))),
				"app/pom.xml": hChild("root", "", "app", hDeps(hTyped("", "tests", ""))),
			}, subjects: hAppM},
		{name: "a managed entry with a classifier manages the dependency with it",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app"), hManaged(hTyped("", "tests", "1.2.3"))),
				"app/pom.xml": hChild("root", "", "app", hDeps(hTyped("", "tests", ""))),
			}, subjects: hAppM},
		{name: "a dependency of type jar written out is the managed jar",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app"), hManaged(r4dep("g", "m", "1.2.3"))),
				"app/pom.xml": hChild("root", "", "app", hDeps(hTyped("jar", "", ""))),
			}, subjects: hAppM},
	}
}

// mavenWholeReviewCases are the trees of the whole-program review's first
// round of the Maven reader (M-1 to M-4; mvn_whole_review1_test.go pins the
// reader's answers to these without Maven). Each is one rule.
func mavenWholeReviewCases() []toolCase {
	rootMarker := "${project.rootDirectory}/rootmarker"
	return []toolCase{
		// M-4: a dependency's <exclusions> written before its coordinates.
		// (That the excluded x:y is no row is pinned without Maven: the
		// harness compares only a dependency one side has.)
		{name: "exclusions written before the coordinates",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app")),
				"app/pom.xml": hChild("root", "", "app", hDeps(wr1Excluding("m", "1.0"))),
			}, subjects: hAppM},
		{name: "a default profile's dependency with its exclusions first",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app")),
				"app/pom.xml": hChild("root", "", "app", hProfiles(hProfile("d", hByDefault, hDeps(wr1Excluding("m", "1.0"))))),
			}, subjects: hAppM},
		{name: "a managed dependency with its exclusions first",
			files: map[string]string{
				"pom.xml": hRoot("root", hModules("app"), hManaged(r4dep("g", "m", "1.0"))),
				"app/pom.xml": hChild("root", "", "app", hDeps("<dependency><exclusions><exclusion><groupId>x</groupId><artifactId>y</artifactId></exclusion></exclusions>"+
					"<groupId>g</groupId><artifactId>m</artifactId><type>jar</type></dependency>")),
			}, subjects: hAppM},
		{name: "a coordinate's tag with white space before its >",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app")),
				"app/pom.xml": hChild("root", "", "app", hDeps("<dependency><groupId >g</groupId><artifactId>m</artifactId><version>1.0</version></dependency>")),
			}, subjects: hAppM},

		// M-1: an import is decided on the type and scope as interpolated.
		{name: "an import whose type is a property that is pom",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app", "bom"), hProps("bt", "pom")),
				"app/pom.xml": hChild("root", "", "app", hManaged(wr1Import("${bt}", "import", "bom")), hDeps(r4dep("g", "m", ""))),
				"bom/pom.xml": hBom(hManaged(r4dep("g", "m", "2.0"))),
			}, subjects: hAppM},
		{name: "an import by a property type, then a plain import", files: wr1TwoBoms(wr1Import("${bt}", "import", "bom"), hProps("bt", "pom")), subjects: hAppM},
		{name: "an import by a property scope, then a plain import", files: wr1TwoBoms(wr1Import("pom", "${sc}", "bom"), hProps("sc", "import")), subjects: hAppM},
		{name: "an import by a property type and scope, then a plain import", files: wr1TwoBoms(wr1Import("${bt}", "${sc}", "bom"), hProps("bt", "pom", "sc", "import")), subjects: hAppM},
		{name: "a property type that is jar with scope import is no import", files: wr1TwoBoms(wr1Import("${bt}", "import", "bom"), hProps("bt", "jar")), subjects: hAppM},
		{name: "a property scope that is compile with type pom is no import", files: wr1TwoBoms(wr1Import("pom", "${sc}", "bom"), hProps("sc", "compile")), subjects: hAppM},
		{name: "a type a property nothing sets is no import", files: wr1TwoBoms(wr1Import("${nothing}", "import", "bom"), ""), subjects: hAppM},
		{name: "a parent's import by a scope the child sets",
			files: map[string]string{
				"pom.xml":      hRoot("root", hModules("app", "bom", "bom2"), hManaged(wr1Import("pom", "${sc}", "bom"), r4import("t", "bom2", "1"))),
				"app/pom.xml":  hChild("root", "", "app", hProps("sc", "import"), hDeps(r4dep("g", "m", ""))),
				"bom/pom.xml":  hBom(hManaged(r4dep("g", "m", "2.0"))),
				"bom2/pom.xml": hPom("<groupId>t</groupId><artifactId>bom2</artifactId><version>1</version><packaging>pom</packaging>", hManaged(r4dep("g", "m", "3.0"))),
			}, subjects: hAppM},
		{name: "an imported BOM's import by a scope it sets",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app", "bom", "bom2", "bom3")),
				"app/pom.xml": hChild("root", "", "app", hManaged(r4import("t", "bom3", "1")), hDeps(r4dep("g", "m", ""))),
				"bom3/pom.xml": hPom("<groupId>t</groupId><artifactId>bom3</artifactId><version>1</version><packaging>pom</packaging>",
					hProps("sc", "import"), hManaged(wr1Import("pom", "${sc}", "bom"), r4import("t", "bom2", "1"))),
				"bom/pom.xml":  hBom(hManaged(r4dep("g", "m", "2.0"))),
				"bom2/pom.xml": hPom("<groupId>t</groupId><artifactId>bom2</artifactId><version>1</version><packaging>pom</packaging>", hManaged(r4dep("g", "m", "3.0"))),
			}, subjects: hAppM},
		{name: "a default profile makes an entry an import by its scope", files: wr1ProfileTree(wr1Import("${bt}", "compile", "bom"), wr1Import("${bt}", "import", "bom")), subjects: hAppM},
		{name: "a default profile makes an import an entry by its scope", files: wr1ProfileTree(wr1Import("${bt}", "import", "bom"), wr1Import("${bt}", "compile", "bom")), subjects: hAppM},
		{name: "a default profile makes a later entry an import by its scope", files: wr1ProfileTreeAfter(hByDefault), subjects: hAppM},
		{name: "an import by a property type manages nothing itself",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app", "bom"), hProps("bt", "pom"), hManaged(wr1Import("${bt}", "import", "bom"))),
				"app/pom.xml": hChild("root", "", "app", hDeps("<dependency><groupId>t</groupId><artifactId>bom</artifactId><type>pom</type></dependency>")),
				"bom/pom.xml": hBom(hManaged(r4dep("g", "m", "2.0"))),
			}, subjects: []toolSubject{{manifest: "app/pom.xml", module: "app", dep: "t:bom"}}},
		{name: "a pom-typed entry by a scope that is compile manages the pom",
			files: map[string]string{
				"pom.xml":     hRoot("root", hModules("app", "bom"), hProps("sc", "compile"), hManaged(wr1Import("pom", "${sc}", "bom"))),
				"app/pom.xml": hChild("root", "", "app", hDeps("<dependency><groupId>t</groupId><artifactId>bom</artifactId><type>pom</type></dependency>")),
				"bom/pom.xml": hBom(hManaged(r4dep("g", "m", "2.0"))),
			}, subjects: []toolSubject{{manifest: "app/pom.xml", module: "app", dep: "t:bom"}}},

		// M-2: ${project.rootDirectory} in a <file> activation.
		{name: "rootDirectory: no .mvn, the marker at the root", files: hWith(hFileProfile("exists", rootMarker), "rootmarker", "x"), subjects: hAppM},
		{name: "rootDirectory: a .mvn at the root, the marker at the root", files: hWith(hFileProfile("exists", rootMarker), "rootmarker", "x", ".mvn/keep", ""), subjects: hAppM},
		{name: "rootDirectory: a .mvn in the module, the marker at the root", files: hWith(hFileProfile("exists", rootMarker), "rootmarker", "x", "app/.mvn/keep", ""), subjects: hAppM},
		{name: "rootDirectory: a .mvn in the module, the marker in the module", files: hWith(hFileProfile("exists", rootMarker), "app/rootmarker", "x", "app/.mvn/keep", ""), subjects: hAppM},
		{name: "rootDirectory: no .mvn, the marker in the module only", files: hWith(hFileProfile("exists", rootMarker), "app/rootmarker", "x"), subjects: hAppM},
		{name: "rootDirectory: the root's pom.xml", files: hFileProfile("exists", "${project.rootDirectory}/pom.xml"), subjects: hAppM},
		{name: "rootDirectory: through a property of the pom", files: hWith(wr1RootTree(hProps("lib.version", "1.2.3", "rd", "${project.rootDirectory}"),
			hProfiles(hProfile("f", hFile("exists", "${rd}/rootmarker"), hNineSet))), "rootmarker", "x"), subjects: hAppM},
		{name: "rootDirectory: missing, the file there", files: hWith(hFileProfile("missing", rootMarker), "rootmarker", "x"), subjects: hAppM},
		{name: "rootDirectory: missing, the file absent", files: hFileProfile("missing", rootMarker), subjects: hAppM},
		{name: "rootDirectory: in the middle of the path", files: hWith(hFileProfile("exists", "x"+rootMarker), "rootmarker", "x"), subjects: hAppM},
		{name: "rootDirectory: no separator after it", files: hWith(hFileProfile("exists", "${project.rootDirectory}rootmarker"), "rootmarker", "x"), subjects: hAppM},
		{name: "rootDirectory: a file named .mvn in the module", files: hWith(hFileProfile("exists", rootMarker), "rootmarker", "x", "app/.mvn", "f"), subjects: hAppM},
		{name: "rootDirectory: the root pom's own profile",
			files: hWith(map[string]string{
				"pom.xml": hRoot("app", hProps("lib.version", "1.2.3"), hDeps(r4dep("g", "m", "${lib.version}")), hProfiles(hProfile("f", hFile("exists", rootMarker), hNineSet))),
			}, "rootmarker", "x"), subjects: []toolSubject{{manifest: "pom.xml", module: "app", dep: "g:m"}}},
		{name: "rootDirectory: a property of the pom of that name", files: hWith(wr1RootTree(hProps("lib.version", "1.2.3", "project.rootDirectory", "nothere"),
			hProfiles(hProfile("f", hFile("exists", rootMarker), hNineSet))), "rootmarker", "x"), subjects: hAppM},
		{name: "rootDirectory: a -D of that name", files: hWith(hFileProfile("exists", rootMarker), "app/rootmarker", "x", ".mvn/maven.config", "-Dproject.rootDirectory=app\n"), subjects: hAppM},
		{name: "rootDirectory: a -D of maven.multiModuleProjectDirectory", files: hWith(hFileProfile("exists", rootMarker), "rootmarker", "x", ".mvn/maven.config", "-Dmaven.multiModuleProjectDirectory=app\n"), subjects: hAppM},

		// M-3: the session's directories in a -D of maven.config.
		{name: "session.rootDirectory in a -D, a file activation by it", files: hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dv=${session.rootDirectory}/rootmarker\n"), subjects: hAppM},
		{name: "maven.multiModuleProjectDirectory in a -D, a file activation by it", files: hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dv=${maven.multiModuleProjectDirectory}/rootmarker\n"), subjects: hAppM},
		{name: "session.topDirectory in a -D, a file activation by it", files: hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dv=${session.topDirectory}/rootmarker\n"), subjects: hAppM},
		{name: "session.rootDirectory through another -D", files: hWith(hFileProfile("exists", "${v}"), "rootmarker", "x", ".mvn/maven.config", "-Dv=${w}/rootmarker\n-Dw=${session.rootDirectory}\n"), subjects: hAppM},
		{name: "session.rootDirectory in a -D, a property activation by it", files: hWith(hManagedTree(hProfiles(hProfile("f", hProperty("v", ""), hNineSet))), ".mvn/maven.config", "-Dv=${session.rootDirectory}\n"), subjects: hAppM},
	}
}

// mavenWholeReviewKnownDifferences are the known differences of those
// trees (knownBuildToolDifferences' rules; kept here, beside the trees).
var mavenWholeReviewKnownDifferences = func() []knownDifference {
	machine := "a <file> activation by a -D of maven.config that holds a directory of the building machine (a session directory, " +
		"maven.multiModuleProjectDirectory): Maven decides it on that machine; the reader does not write the machine's directory into a value, and withholds"
	var out []knownDifference
	for _, c := range []string{"session.rootDirectory in a -D, a file activation by it", "maven.multiModuleProjectDirectory in a -D, a file activation by it",
		"session.topDirectory in a -D, a file activation by it", "session.rootDirectory through another -D"} {
		out = append(out, knownDifference{tool: "maven", caseName: c, manifest: "app/pom.xml", dep: "g:m",
			toolSays: "9.9.9", readerSays: answerWithheldPrefix + model.VersionReasonProfileNotDetermined, class: classWithheld, rule: machine})
	}
	return append(out, knownDifference{tool: "maven", caseName: "rootDirectory: no separator after it", manifest: "app/pom.xml", dep: "g:m",
		toolSays: "1.2.3", readerSays: answerWithheldPrefix + model.VersionReasonProfileNotDetermined, class: classWithheld,
		rule: "the root directory's name with a name after it, at the top of the clone, is a directory beside the clone: the building machine's, and withheld"})
}()

// mavenModel is what one run of Maven said of one tree.
type mavenModel struct {
	// declared is, per module (artifactId), every version the effective
	// model declares a dependency ("group:artifact") at.
	declared map[string]map[string][]string
	// refused are the dependencies Maven refused the build for, having no
	// version for them.
	refused map[string]bool
	// orphans are the modules Maven refused the build for, not finding
	// their parent.
	orphans map[string]bool
}

type effectiveProject struct {
	ArtifactID   string `xml:"artifactId"`
	Dependencies []struct {
		GroupID    string `xml:"groupId"`
		ArtifactID string `xml:"artifactId"`
		Version    string `xml:"version"`
	} `xml:"dependencies>dependency"`
}

// mavenMissingVersionRE is Maven's refusal of a dependency with no version:
// "'dependencies.dependency.version' for g:m:jar is missing."
var mavenMissingVersionRE = regexp.MustCompile(`'dependencies\.dependency\.version' for ([^:\s]+:[^:\s]+):\S+ is missing`)

// mavenParentNotFoundRE is its refusal of a module whose parent it cannot
// find: "Non-resolvable parent POM for t:app:1: ...".
var mavenParentNotFoundRE = regexp.MustCompile(`Non-resolvable parent POM for [^:\s]+:([^:\s]+):`)

// mavenEffectiveModel runs Maven over the tree at root.
func mavenEffectiveModel(t *testing.T, root, localRepo string) mavenModel {
	t.Helper()
	scratch := t.TempDir()
	settings := filepath.Join(scratch, "settings.xml")
	if err := os.WriteFile(settings, []byte(mavenEmptySettings), 0o600); err != nil {
		t.Fatal(err)
	}
	effective := filepath.Join(scratch, "effective-pom.xml")
	out, err := runBuildTool(t, root, nil, "mvn", "-q", "-B", "-s", settings, "-gs", settings, "-Dmaven.repo.local="+localRepo, mavenHelpGoal, "-Doutput="+effective)
	m := mavenModel{declared: map[string]map[string][]string{}, refused: map[string]bool{}, orphans: map[string]bool{}}
	if err != nil {
		for _, hit := range mavenMissingVersionRE.FindAllStringSubmatch(out, -1) {
			m.refused[hit[1]] = true
		}
		for _, hit := range mavenParentNotFoundRE.FindAllStringSubmatch(out, -1) {
			m.orphans[hit[1]] = true
		}
		if len(m.refused)+len(m.orphans) == 0 {
			t.Fatalf("mvn failed, and neither for a dependency with no version nor for a parent it could not find (%v):\n%s", err, out)
		}
		return m
	}
	data, rerr := os.ReadFile(effective)
	if rerr != nil {
		t.Fatalf("mvn wrote no effective pom: %v\n%s", rerr, out)
	}
	// One module: the document is its <project>. More: <projects> of them.
	var doc struct {
		XMLName  xml.Name
		Projects []effectiveProject `xml:"project"`
	}
	if err := xml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("the effective pom is not XML: %v", err)
	}
	projects := doc.Projects
	if doc.XMLName.Local == "project" {
		var one effectiveProject
		if err := xml.Unmarshal(data, &one); err != nil {
			t.Fatalf("the effective pom is not XML: %v", err)
		}
		projects = []effectiveProject{one}
	}
	if len(projects) == 0 {
		t.Fatalf("the effective pom holds no project:\n%s", data)
	}
	for _, p := range projects {
		deps := map[string][]string{}
		for _, d := range p.Dependencies {
			key := strings.TrimSpace(d.GroupID) + ":" + strings.TrimSpace(d.ArtifactID)
			deps[key] = append(deps[key], strings.TrimSpace(d.Version))
		}
		m.declared[strings.TrimSpace(p.ArtifactID)] = deps
	}
	return m
}

// answer is Maven's answer for one subject.
func (m mavenModel) answer(t *testing.T, s toolSubject) string {
	t.Helper()
	switch {
	case m.orphans[s.module]:
		return answerParentNotFound
	case m.refused[s.dep]:
		return answerNoVersion
	case len(m.refused)+len(m.orphans) != 0:
		t.Fatalf("mvn refused the build for %v and %v, which is not the subject %s of %s: the tree gives no model to compare", m.refused, m.orphans, s.dep, s.module)
	}
	deps, ok := m.declared[s.module]
	if !ok {
		return answerNotInBuild
	}
	versions := append([]string(nil), deps[s.dep]...)
	if len(versions) == 0 {
		return answerNoRow
	}
	for i, v := range versions {
		if v == "" {
			versions[i] = answerNoVersion
		}
	}
	sort.Strings(versions)
	return strings.Join(versions, answerRowSeparator)
}

// runMavenCase runs one case and judges each of its subjects.
func runMavenCase(t *testing.T, r differenceReporter, known *knownDifferences, localRepo string, c toolCase) {
	t.Helper()
	if len(c.subjects) == 0 {
		t.Fatalf("%s: a case with no subject compares nothing", c.name)
	}
	model := mavenEffectiveModel(t, writeToolTree(t, c.files, nil), localRepo)
	// The reader has a tree of its own: Maven's run leaves nothing in it.
	readerRoot := writeToolTree(t, c.files, c.readerFiles)
	for _, s := range c.subjects {
		toolSays, readerSays := model.answer(t, s), readerAnswer(t, readerRoot, s)
		t.Logf("%s %s: maven %q, reader %q", s.manifest, s.dep, toolSays, readerSays)
		known.compare(r, "maven", c.name, s, toolSays, readerSays)
	}
}

// TestTheMavenReaderAnswersAsMavenDoes runs Maven over every generated tree
// and compares, the known differences apart.
func TestTheMavenReaderAnswersAsMavenDoes(t *testing.T) {
	requireBuildTool(t, "mvn")
	localRepo := toolDir(t, "AVELOXIS_TEST_MAVEN_REPO")
	logToolVersion(t, nil, "mvn")
	known := newKnownDifferences(append(append([]knownDifference(nil), knownBuildToolDifferences...), mavenWholeReviewKnownDifferences...))
	seen := map[string]bool{}
	for _, c := range append(mavenToolCases(), mavenWholeReviewCases()...) {
		if seen[c.name] {
			t.Fatalf("two cases are named %q", c.name)
		}
		seen[c.name] = true
		t.Run(c.name, func(t *testing.T) { runMavenCase(t, t, known, localRepo, c) })
	}
	known.unmet(t, "maven")
}

// The control. The reader is given a tree in which the managed version was
// changed (9.9.9 where Maven's tree has 1.2.3): the harness must report
// exactly that, with both answers. And a case that today DIFFERS must be
// reported when the table does not list it.
func TestBuildToolHarnessSeesAPlantedMavenDifference(t *testing.T) {
	requireBuildTool(t, "mvn")
	localRepo := toolDir(t, "AVELOXIS_TEST_MAVEN_REPO")

	planted := toolCase{name: "planted", files: hManagedTree(), subjects: hAppM}
	planted.readerFiles = map[string]string{"pom.xml": strings.Replace(planted.files["pom.xml"], "1.2.3", "9.9.9", 1)}
	if planted.readerFiles["pom.xml"] == planted.files["pom.xml"] {
		t.Fatal("the plant changed nothing: the tree no longer writes 1.2.3")
	}
	var rec recordedReports
	runMavenCase(t, &rec, newKnownDifferences(nil), localRepo, planted)
	if len(rec.msgs) != 1 || !strings.Contains(rec.msgs[0], `maven says "1.2.3", the reader says "9.9.9" (class wrong)`) {
		t.Errorf("a planted wrong version was reported as %q; want one report with Maven's 1.2.3 and the reader's 9.9.9", rec.msgs)
	}

	// The same tree with nothing planted is reported clean: the report
	// above is the plant's, not the harness's.
	planted.readerFiles = nil
	rec = recordedReports{}
	runMavenCase(t, &rec, newKnownDifferences(nil), localRepo, planted)
	if len(rec.msgs) != 0 {
		t.Errorf("the tree with nothing planted was reported: %q", rec.msgs)
	}

	// A listed difference for a subject that agrees is reported as gone.
	rec = recordedReports{}
	gone := []knownDifference{{tool: "maven", caseName: "planted", manifest: "app/pom.xml", dep: "g:m", toolSays: "1.2.3", readerSays: "9.9.9", class: classWrong, rule: "none"}}
	runMavenCase(t, &rec, newKnownDifferences(gone), localRepo, planted)
	if len(rec.msgs) != 1 || !strings.Contains(rec.msgs[0], "a known difference is gone") {
		t.Errorf("a listed difference that is not there was reported as %q", rec.msgs)
	}
}
