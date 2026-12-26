// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"testing"
)

// A dependencyManagement entry BELOW the pom that declares the dependency.
// A module inherits its parents' dependencies, and each is managed by the
// module's own effective dependencyManagement: an entry of a pom between
// the declaring pom and the module is the one that gives the inherited
// dependency its version there. The reader stores an inherited dependency
// once, as a row of the pom that declares it, so no row has that entry's
// version: the entry must not be noted as unused, which would close the
// findings on a version a module is built with.
//
// The trees: root (an aggregator) lists par; par is the parent of mid and
// app2; mid is the parent of app. Every expectation is Maven's (Maven
// 3.10.3, `mvn -o -X -fae test-compile`, a private local repository): the
// debug log prints each project's dependencies as the effective model has
// them.

// inheritTree is that tree, with a body for each pom.
func inheritTree(rootBody, par, mid, app, app2 string) map[string]string {
	child := func(parent, artifact, packaging, modules, body string) string {
		return edgeHead + `<parent><groupId>s1</groupId><artifactId>` + parent + `</artifactId><version>1.0</version></parent>
<artifactId>` + artifact + `</artifactId>` + packaging + modules + body + `</project>`
	}
	return map[string]string{
		"pom.xml":             edgeRoot("s1", []string{"par"}, rootBody),
		"par/pom.xml":         child("root", "par", edgePom, "<modules><module>mid</module><module>app2</module></modules>", par),
		"par/mid/pom.xml":     child("par", "mid", edgePom, "<modules><module>app</module></modules>", mid),
		"par/mid/app/pom.xml": child("mid", "app", "", "", app),
		"par/app2/pom.xml":    child("par", "app2", "", "", app2),
	}
}

func TestAnEntryAnInheritedDependencyMayTakeIsNotUnused(t *testing.T) {
	v := func(version string) string { return "<version>" + version + "</version>" }
	m := func(inner string) string { return edgeDep("g", "m", inner) }
	on := func(body string) string {
		return "<profiles><profile><id>p</id><activation><activeByDefault>true</activeByDefault></activation>" + body + "</profile></profiles>"
	}
	off := func(body string) string { return "<profiles><profile><id>p</id>" + body + "</profile></profiles>" }
	const midEntry = "par/mid/pom.xml g:m@2.2"
	for _, c := range []struct {
		name string
		// maven is what Maven's log gives app and app2.
		maven                         string
		rootBody, par, mid, app, app2 string
		// kept: mid's entry for g:m at 2.2 stays inventoried; gone: a row
		// of a module has its version, and the entry leaves no row and no
		// note; otherwise it is noted as unused.
		kept, gone bool
	}{
		{name: "the parent declares it with no version, and mid manages it again",
			maven: "app: g:m:jar:2.2 [compile]; app2: g:m:jar:1.1 [compile]",
			par:   edgeManaged(m(v("1.1"))) + edgeDeps(m("")), mid: edgeManaged(m(v("2.2"))), kept: true},
		{name: "the pom two levels up declares it",
			maven:    "app: g:m:jar:2.2 [compile]; app2: g:m:jar:1.1 [compile]",
			rootBody: edgeManaged(m(v("1.1"))) + edgeDeps(m("")), mid: edgeManaged(m(v("2.2"))), kept: true},
		{name: "a profile of the parent that is on declares it",
			maven: "app: g:m:jar:2.2 [compile]; app2: g:m:jar:1.1 [compile]",
			par:   edgeManaged(m(v("1.1"))) + on(edgeDeps(m(""))), mid: edgeManaged(m(v("2.2"))), kept: true},
		// A declaration inside a profile is a row whether or not the profile
		// is part of the build, and is read as if it were on: with -Pp Maven
		// gives app g:m at 2.2. Without it neither module has g:m.
		{name: "a profile of the parent that is off declares it",
			maven: "no dependency in app or app2 (with the profile off)",
			par:   edgeManaged(m(v("1.1"))) + off(edgeDeps(m(""))), mid: edgeManaged(m(v("2.2"))), kept: true},
		// The entry's version is given only to a dependency that writes
		// none: here the parent's declaration writes its own, and mid's
		// entry gives app its scope alone.
		{name: "the parent declares it with a version of its own",
			maven: "app: g:m:jar:1.0 [test]; app2: g:m:jar:1.0 [compile]",
			par:   edgeDeps(m(v("1.0"))), mid: edgeManaged(m(v("2.2") + "<scope>test</scope>"))},
		// A plugin's own dependency is no dependency of the project, and
		// no module inherits it.
		{name: "the parent declares it as a plugin's dependency",
			maven: "no dependency in app or app2",
			par: "<build><plugins><plugin><groupId>org.x</groupId><artifactId>p</artifactId><version>1</version>" +
				edgeDeps(m(v("1.0"))) + "</plugin></plugins></build>",
			mid: edgeManaged(m(v("2.2")))},
		// A pom beside mid is no pom above it.
		{name: "a module beside mid declares it",
			maven: "app: no dependency; app2: g:m:jar:1.1 [compile]",
			par:   edgeManaged(m(v("1.1"))), mid: edgeManaged(m(v("2.2"))), app2: edgeDeps(m(""))},
		// A module BELOW the entry that declares the dependency itself is a
		// row with the entry's version: the entry is that row, as before.
		{name: "a module below mid declares it",
			maven: "app: g:m:jar:2.2 [compile]",
			mid:   edgeManaged(m(v("2.2"))), app: edgeDeps(m("")), gone: true},
		// Both at once: the row of the module below is the entry's row, and
		// the entry is not kept beside it.
		{name: "the parent declares it, and a module below mid declares it too",
			maven: "app: g:m:jar:2.2 [compile]; app2: g:m:jar:1.1 [compile]",
			par:   edgeManaged(m(v("1.1"))) + edgeDeps(m("")), mid: edgeManaged(m(v("2.2"))), app: edgeDeps(m("")), gone: true},
		// The pom that holds the entry declares the dependency itself, for
		// another kind, which another entry of it manages: the declaration
		// is a row at that entry's version, and nothing takes the jar's.
		{name: "the pom itself declares it for another kind",
			maven: "app: g:m:jar:tests:5.5 [compile]",
			mid:   edgeManaged(m(v("2.2")), m(v("5.5")+"<type>test-jar</type>")) + edgeDeps(m("<type>test-jar</type>"))},
		{name: "nothing declares it",
			maven: "no dependency in app or app2",
			mid:   edgeManaged(m(v("2.2")))},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, res := readTree(t, nil, inheritTree(c.rootBody, c.par, c.mid, c.app, c.app2))
			if len(res.NotWhole) != 0 {
				t.Fatalf("the tree is not read whole: %+v (the fixture moved)", res.NotWhole)
			}
			kept, unused := names(res.Kept), names(res.Unused)
			if c.gone {
				// app's row has the version; the entry leaves no row and no note.
				if !has(kept, "par/mid/app/pom.xml g:m@2.2") || has(kept, midEntry) || has(unused, midEntry) {
					t.Errorf("kept %v, unused %v; want app's row at 2.2 and nothing of mid's entry (Maven: %s)", kept, unused, c.maven)
				}
				return
			}
			if got := has(kept, midEntry); got != c.kept {
				t.Errorf("mid's entry kept = %v, want %v; kept %v (Maven: %s)", got, c.kept, kept, c.maven)
			}
			if got := has(unused, midEntry); got == c.kept {
				t.Errorf("mid's entry noted as unused = %v, want %v; unused %v (Maven: %s)", got, !c.kept, unused, c.maven)
			}
		})
	}
}

// The entry that is kept is the entry's own row: marked as an entry, at the
// version it manages, in the pom that writes it. And the parent's entry,
// whose version the parent's own declaration took, is that declaration's
// row as before.
func TestAnEntryKeptForAnInheritedDependencyIsItsOwnRow(t *testing.T) {
	m := func(inner string) string { return edgeDep("g", "m", inner) }
	_, res := readTree(t, nil, inheritTree("", edgeManaged(m("<version>1.1</version>"))+edgeDeps(m("")), edgeManaged(m("<version>2.2</version>")), "", ""))
	entries, rows := 0, 0
	for _, d := range res.Kept {
		if d.Name != "g:m" {
			continue
		}
		switch {
		case d.ManagedEntry && d.ManifestPath == "par/mid/pom.xml" && d.Version == "2.2":
			entries++
		case !d.ManagedEntry && d.ManifestPath == "par/pom.xml" && d.Version == "1.1" && d.VersionSource == SourceManaged:
			rows++
		default:
			t.Errorf("an unexpected row for g:m is kept: %+v", d)
		}
	}
	if entries != 1 || rows != 1 {
		t.Errorf("kept: %d of mid's entry and %d of par's declaration, want one of each: %v", entries, rows, names(res.Kept))
	}
	if len(res.Unused) != 0 {
		t.Errorf("noted as unused: %v; want nothing (par's entry is its declaration's row)", names(res.Unused))
	}
}

// The declaration above the entry has no version the reader stores: two
// builds read the parent, each with a version of its own for it (-Dv), so
// the parent's row is withheld. It is still a dependency that writes no
// version, and the module below takes the nearer entry's for it. Maven,
// started at the root (-Dv=1.1) and in top2 (-Dv=1.2): app has
// "g:m:jar:2.2 [compile]" in both.
func TestAnEntryBelowADeclarationWhoseVersionIsWithheldIsNotUnused(t *testing.T) {
	m := func(inner string) string { return edgeDep("g", "m", inner) }
	aggregator := func(artifact, module string) string {
		return edgeHead + `<groupId>s1</groupId><artifactId>` + artifact + `</artifactId><version>1.0</version>` + edgePom +
			`<modules><module>` + module + `</module></modules></project>`
	}
	_, res := readTree(t, nil, map[string]string{
		"pom.xml":                aggregator("root", "par"),
		".mvn/maven.config":      "-Dv=1.1\n",
		"top2/pom.xml":           aggregator("top2", "../par"),
		"top2/.mvn/maven.config": "-Dv=1.2\n",
		"par/pom.xml": edgeHead + `<groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version>` + edgePom +
			`<modules><module>mid</module></modules>` + edgeManaged(m("<version>${v}</version>")) + edgeDeps(m("")) + `</project>`,
		"par/mid/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version></parent>
<artifactId>mid</artifactId>` + edgePom + `<modules><module>app</module></modules>` + edgeManaged(m("<version>2.2</version>")) + `</project>`,
		"par/mid/app/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>mid</artifactId><version>1.0</version></parent>
<artifactId>app</artifactId></project>`,
	})
	if len(res.NotWhole) != 0 {
		t.Fatalf("the tree is not read whole: %+v (the fixture moved)", res.NotWhole)
	}
	kept, unused := names(res.Kept), names(res.Unused)
	if !has(kept, "par/pom.xml g:m@") {
		t.Fatalf("kept %v; want the parent's declaration with no version, the builds giving it 1.1 and 1.2 (the fixture moved)", kept)
	}
	if !has(kept, "par/mid/pom.xml g:m@2.2") || has(unused, "par/mid/pom.xml g:m@2.2") {
		t.Errorf("kept %v, unused %v; want mid's entry at 2.2 kept (Maven: app has g:m:jar:2.2 in both builds)", kept, unused)
	}
}

// A BOM import is no entry a dependency takes a version from: its own
// coordinates are noted as before, whatever a pom above declares. Here the
// parent declares g:bom (the jar) and manages it at 1.0, and mid imports
// the BOM g:bom at 2.0, a module of the build. Maven: app and app2 have
// "g:bom:jar:1.0 [compile]".
func TestABOMImportIsNotKeptForAnInheritedDependencyOfItsName(t *testing.T) {
	b := func(inner string) string { return edgeDep("g", "bom", inner) }
	files := inheritTree("", edgeManaged(b("<version>1.0</version>"))+edgeDeps(b("")),
		edgeManaged(b("<version>2.0</version><type>pom</type><scope>import</scope>")), "", "")
	files["pom.xml"] = edgeRoot("s1", []string{"bom", "par"}, "")
	files["bom/pom.xml"] = edgeHead + `<groupId>g</groupId><artifactId>bom</artifactId><version>2.0</version>` + edgePom + `</project>`
	_, res := readTree(t, nil, files)
	if len(res.NotWhole) != 0 {
		t.Fatalf("the tree is not read whole: %+v (the fixture moved)", res.NotWhole)
	}
	kept, unused := names(res.Kept), names(res.Unused)
	if !has(kept, "par/pom.xml g:bom@1.0") {
		t.Fatalf("kept %v; want the parent's declaration at 1.0 (the fixture moved)", kept)
	}
	if !has(unused, "par/mid/pom.xml g:bom@2.0") || has(kept, "par/mid/pom.xml g:bom@2.0") {
		t.Errorf("kept %v, unused %v; want mid's import noted, as every BOM import's own coordinates are", kept, unused)
	}
}
