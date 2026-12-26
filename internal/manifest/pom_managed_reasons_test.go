// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"reflect"
	"strings"
	"testing"

	"github.com/aveloxis/aveloxis/internal/srctest"
)

// The reasons a Maven tree is not read whole are one list in the code
// (mavenTreeGap), and the two pages that describe the stored column list
// every one of them. A reason is stored as its text
// (repo_dependency_coverage.maven_trees_not_whole), so the texts are pinned
// here: changing one changes what a query on the column finds.
//
// One was changed on purpose in 0.30.4. The reason for a profile that holds
// dependencyManagement read "dependencyManagement inside a profile is not
// applied", which is not so: the stages apply the entries of a profile that
// is on. It now says what is the case wherever it is recorded. Rows stored
// by an earlier release keep the old text until the repository is analysed
// again; nothing reads the text to decide anything
// (TestTheOldReasonForAProfileIsNotGiven).

// mavenTreeGapReasonsPinned are the stored texts, in the order of the
// constants.
var mavenTreeGapReasonsPinned = []string{
	"a pom could not be read or parsed",
	"a parent pom could not be obtained",
	"a module could not be read",
	"a profile holds dependencyManagement entries",
	"the build's command line (.mvn) could not be read",
	"a profile's activation depends on the machine that builds",
	"an imported BOM could not be obtained",
	"a BOM import matches more than one pom of the repository",
	"an imported BOM could not be read whole",
}

func TestTheReasonsAMavenTreeIsNotWholeAreOneList(t *testing.T) {
	if got := MavenTreeGapReasons(); !reflect.DeepEqual(got, mavenTreeGapReasonsPinned) {
		t.Errorf("MavenTreeGapReasons() =\n%q\nwant\n%q", got, mavenTreeGapReasonsPinned)
	}
	// Every constant has a text of its own: one with none would be stored
	// as an empty reason, and two alike could not be told apart.
	seen := map[string]mavenTreeGap{}
	for g := gapNone + 1; g < mavenTreeGaps; g++ {
		text := mavenTreeGapTexts[g]
		if text == "" {
			t.Errorf("reason %d has no text", g)
		}
		if other, twice := seen[text]; twice {
			t.Errorf("reasons %d and %d have the same text %q", other, g, text)
		}
		seen[text] = g
	}
	if mavenTreeGapTexts[gapNone] != "" {
		t.Errorf("no reason has the text %q", mavenTreeGapTexts[gapNone])
	}
	// The extensions reason is given only where an extension is taken to
	// change a model; it is listed exactly then.
	listed := false
	for _, r := range MavenTreeGapReasons() {
		listed = listed || r == mavenTreeGapTexts[gapExtensions]
	}
	if listed == mvnExtensionsChangeNothing {
		t.Errorf("the extensions reason is listed = %v while mvnExtensionsChangeNothing = %v", listed, mvnExtensionsChangeNothing)
	}
}

// SettleMavenManaged files a reason by its constant: a text written at a
// site would be a reason outside the list.
func TestSettleFilesAReasonByItsConstant(t *testing.T) {
	body := srctest.StripGoComments(srctest.PackageFunc(t, "internal/manifest", "func (w *Walk) SettleMavenManaged("))
	sites := 0
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		rest, ok := strings.CutPrefix(line, "gapOf[p] = ")
		if !ok {
			continue
		}
		sites++
		if !strings.HasPrefix(rest, "gap") || strings.ContainsAny(rest, "\"`") {
			t.Errorf("a reason filed without its constant: %s", line)
		}
	}
	// The sites of today; fewer means the scan lost its subject.
	srctest.MinCount(t, "sites that file a reason", sites, 10)
	if !strings.Contains(body, "map[string]mavenTreeGap{}") {
		t.Error("gapOf no longer holds mavenTreeGap constants: the scan above reads nothing that binds")
	}
}

// Both pages list every reason the code can give, as stored.
func TestTheDocsListEveryReasonAMavenTreeIsNotWhole(t *testing.T) {
	for _, page := range []string{"docs/schema.md", "docs/architecture/analysis.md"} {
		text := srctest.Read(t, page)
		for _, reason := range MavenTreeGapReasons() {
			if !strings.Contains(text, "`"+reason+"`") {
				t.Errorf("%s does not list the reason `%s` (maven_trees_not_whole)", page, reason)
			}
		}
	}
	// A reason that cannot be given is not documented as one.
	if mvnExtensionsChangeNothing {
		for _, page := range []string{"docs/schema.md", "docs/architecture/analysis.md"} {
			if strings.Contains(srctest.Read(t, page), mavenTreeGapTexts[gapExtensions]) {
				t.Errorf("%s lists the extensions reason, which is not given", page)
			}
		}
	}
}

// Each reason is given by the tree it names, and every reason the code can
// give has a tree here: a reason added to the list without one fails.
func TestEachReasonAMavenTreeIsNotWholeIsGiven(t *testing.T) {
	const head = `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version><packaging>pom</packaging>`
	// entry is what makes a tree one that holds managed entries: only such
	// a tree is reported.
	const entry = `<dependencyManagement><dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>1</version></dependency></dependencies></dependencyManagement>`
	imports := func(group, artifact string) string {
		return `<dependencyManagement><dependencies>` + r4import(group, artifact, "1") + `</dependencies></dependencyManagement>`
	}
	bom := func(extra string) string {
		return `<project>` + extra + `<groupId>t</groupId><artifactId>bom</artifactId><version>1</version><packaging>pom</packaging></project>`
	}
	trees := map[string]map[string]string{
		"a pom could not be read or parsed": {
			"pom.xml":     head + `<modules><module>bad</module></modules>` + entry + `</project>`,
			"bad/pom.xml": `this is no pom`,
		},
		"a parent pom could not be obtained": {
			"pom.xml": `<project><parent><groupId>far</groupId><artifactId>away</artifactId><version>1</version><relativePath/></parent><artifactId>a</artifactId>` + entry + `</project>`,
		},
		"a module could not be read": {
			"pom.xml": head + `<modules><module>gone</module></modules>` + entry + `</project>`,
		},
		"a profile holds dependencyManagement entries": {
			"pom.xml": head + `<profiles><profile><id>p</id>` + entry + `</profile></profiles></project>`,
		},
		"the build's command line (.mvn) could not be read": {
			"pom.xml":           head + entry + `</project>`,
			".mvn/maven.config": "-s\ns.xml\n",
			"s.xml":             `<settings/>`,
		},
		"a profile's activation depends on the machine that builds": {
			"pom.xml": head + entry + `<profiles><profile><id>p</id><activation><os><family>windows</family></os></activation>` +
				`<properties><v>2</v></properties></profile></profiles></project>`,
		},
		"an imported BOM could not be obtained": {
			"pom.xml": head + imports("far", "bom") + `</project>`,
		},
		"a BOM import matches more than one pom of the repository": {
			"pom.xml":    head + `<modules><module>b1</module><module>b2</module></modules>` + imports("t", "bom") + `</project>`,
			"b1/pom.xml": bom(""),
			"b2/pom.xml": bom(""),
		},
		// The BOM is a pom of the same tree, not whole for a reason of its
		// own (its parent); the tree is named with the reason of the first
		// such pom in byte order of the paths, which is the importer's.
		"an imported BOM could not be read whole": {
			"pom.xml":      head + `<modules><module>a</module><module>zbom</module></modules></project>`,
			"a/pom.xml":    `<project><groupId>t</groupId><artifactId>a</artifactId><version>1</version>` + imports("t", "bom") + `</project>`,
			"zbom/pom.xml": bom(`<parent><groupId>far</groupId><artifactId>away</artifactId><version>1</version><relativePath/></parent>`),
		},
	}
	for _, reason := range MavenTreeGapReasons() {
		files, ok := trees[reason]
		if !ok {
			t.Errorf("no tree here is given the reason %q: add one with the reason", reason)
			continue
		}
		_, res := readTree(t, nil, files)
		var got []string
		for _, gap := range res.NotWhole {
			got = append(got, gap.Root+": "+gap.Reason)
		}
		if len(res.NotWhole) != 1 || res.NotWhole[0].Reason != reason {
			t.Errorf("the tree for %q is not whole for %q; want that one reason", reason, got)
		}
	}
	if len(trees) != len(MavenTreeGapReasons()) {
		t.Errorf("%d trees for %d reasons: a tree here names a reason the code does not give", len(trees), len(MavenTreeGapReasons()))
	}
}

// The reason for a profile that holds dependencyManagement is recorded for
// a tree with such a profile whether the profile is part of the build read
// or not, and says only what is so in both: on by default (its entries ARE
// applied: the dependency below has the profile's version), and switched
// on by a property nothing sets (off in the build read; the dependency has
// no version). A profile whose state only the building machine decides
// gives the tree the reason that says so, which is found later: a tree
// with several reasons is named with one. The text the reason had until
// 0.30.4 is given by nothing.
func TestTheReasonForAProfileThatManagesIsTrueWhateverItsState(t *testing.T) {
	const reason = "a profile holds dependencyManagement entries"
	const old = "dependencyManagement inside a profile is not applied"
	const head = `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version>`
	const entry = `<dependencyManagement><dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>7</version></dependency></dependencies></dependencyManagement>`
	const dep = `<dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId></dependency></dependencies>`
	const machine = "a profile's activation depends on the machine that builds"
	for _, c := range []struct {
		name, activation string
		// version is what the dependency the profile manages is given.
		version, why string
		reason       string
	}{
		{"on by default", `<activation><activeByDefault>true</activeByDefault></activation>`, "7", "", reason},
		{"on by a property nothing sets", `<activation><property><name>never.set</name></property></activation>`, "", "", reason},
		{"of a state the building machine decides", `<activation><os><family>windows</family></os></activation>`, "", "profile_not_determined", machine},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, res := readTree(t, nil, map[string]string{
				"pom.xml": head + dep + `<profiles><profile><id>p</id>` + c.activation + entry + `</profile></profiles></project>`,
			})
			if len(res.NotWhole) != 1 || res.NotWhole[0].Reason != c.reason {
				t.Errorf("the tree is not whole for %+v; want the one reason %q", res.NotWhole, c.reason)
			}
			rows := 0
			for _, d := range res.Kept {
				if d.Name != "g:m" || d.ManagedEntry {
					continue
				}
				rows++
				if d.Version != c.version || d.VersionReason != c.why {
					t.Errorf("the dependency the profile manages: version %q, reason %q; want %q, %q", d.Version, d.VersionReason, c.version, c.why)
				}
			}
			if rows != 1 {
				t.Errorf("%d dependency rows for g:m, want one: %+v", rows, res.Kept)
			}
		})
	}
	for _, r := range MavenTreeGapReasons() {
		if r == old {
			t.Errorf("the reason %q is still given: it says the entries are not applied, and they are", old)
		}
	}
	for g := gapNone + 1; g < mavenTreeGaps; g++ {
		if mavenTreeGapTexts[g] == old {
			t.Errorf("reason %d still has the text %q", g, old)
		}
	}
}

// An empty dependencyManagement in a profile holds no entry, and is no
// reason: the text says "entries".
func TestAProfileWithAnEmptyDependencyManagementIsNoReason(t *testing.T) {
	const head = `<project><groupId>t</groupId><artifactId>root</artifactId><version>1</version>`
	const entry = `<dependencyManagement><dependencies><dependency><groupId>g</groupId><artifactId>m</artifactId><version>7</version></dependency></dependencies></dependencyManagement>`
	for _, empty := range []string{`<dependencyManagement/>`, `<dependencyManagement><dependencies/></dependencyManagement>`} {
		_, res := readTree(t, nil, map[string]string{
			"pom.xml": head + entry + `<profiles><profile><id>p</id>` + empty + `</profile></profiles></project>`,
		})
		if len(res.NotWhole) != 0 {
			t.Errorf("a profile with %s: the tree is not whole for %+v; want it read whole", empty, res.NotWhole)
		}
	}
}
