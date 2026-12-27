// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"reflect"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// An entry is noted as unused when no dependency took its version. That is
// known only where every dependency that could take it is decided. A
// dependency of the entry's name that was left with no version may yet
// take the entry in some build of the repository where
//
//   - an entry that was read would give it that entry's version, and the
//     row does not carry it: a profile the building machine activates
//     declares the dependency with a version, or the builds of the
//     repository give it different versions; or
//   - which entry manages it is not known: its type is a value of the
//     machine, or an entry keyed by such a value stands before the others.
//
// The entry is not noted while its tree has such a dependency. A
// dependency that an entry manages in every build, though at no version
// that can be said, takes no other entry; nor does one of another kind
// than the entry's, or one that a profile of the default build declares
// with a version.
//
// The tree: root manages g:m, and app, its module, declares g:m. Each
// "maven" is Maven 3.10.3's answer for app (`mvn -o -X -fae test-compile`).

func openTree(rootBody, appBody string, more map[string]string) map[string]string {
	files := map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"app"}, rootBody),
		"app/pom.xml": edgeModule("s1", "app", appBody),
	}
	for rel, body := range more {
		files[rel] = body
	}
	return files
}

func TestAnEntryADeclarationMayYetTakeIsNotUnused(t *testing.T) {
	v := func(version string) string { return "<version>" + version + "</version>" }
	m := func(inner string) string { return edgeDep("g", "m", inner) }
	profile := func(activation, body string) string {
		return "<profiles><profile><id>p</id>" + activation + body + "</profile></profiles>"
	}
	const (
		onByDefault = "<activation><activeByDefault>true</activeByDefault></activation>"
		onWindows   = "<activation><os><family>windows</family></os></activation>"
	)
	top2 := edgeHead + `<groupId>s1</groupId><artifactId>top2</artifactId><version>1.0</version>` + edgePom +
		`<modules><module>../app</module></modules></project>`
	for _, c := range []struct {
		name, maven       string
		rootBody, appBody string
		more              map[string]string
		// entry is root's entry, as "name@version"; kept: it stays
		// inventoried; otherwise it is noted as unused.
		entry string
		kept  bool
		// reason is the reason app's declaration is given no version with.
		reason string
	}{
		{name: "a profile the machine activates declares it with a version", maven: "g:m:jar:4 [compile] (macOS, the windows profile off)",
			rootBody: edgeManaged(m(v("4"))), appBody: edgeDeps(m("")) + profile(onWindows, edgeDeps(m(v("2")))),
			entry: "g:m@4", kept: true, reason: model.VersionReasonProfileNotDetermined},
		{name: "an entry keyed by a value of the machine stands before it", maven: "g:m:jar:4 [compile] with the variable set to x; unset, the pom is refused",
			rootBody: edgeManaged(edgeDep("${env.AVELOXIS_OPEN_PROBE}", "m", v("9")), m(v("4"))), appBody: edgeDeps(m("")),
			entry: "g:m@4", kept: true, reason: model.VersionReasonValueNotRead},
		{name: "the declaration's type is a value of the machine", maven: "g:m:jar:4 [compile] with the variable set to jar",
			rootBody: edgeManaged(m(v("4"))), appBody: edgeDeps(m("<type>${env.AVELOXIS_OPEN_TYPE}</type>")),
			entry: "g:m@4", kept: true, reason: model.VersionReasonValueNotRead},
		{name: "two builds give the entry two versions", maven: "g:m:jar:1.0 started at the root (-Dv=1.0), g:m:jar:2.0 started in top2 (-Dv=2.0)",
			rootBody: edgeManaged(m(v("${v}"))), appBody: edgeDeps(m("")),
			more:  map[string]string{".mvn/maven.config": "-Dv=1.0\n", "top2/pom.xml": top2, "top2/.mvn/maven.config": "-Dv=2.0\n"},
			entry: "g:m@1.0", kept: true, reason: model.VersionReasonValueNotRead},
		{name: "two builds, and the declaration's type is a value of the machine", maven: "with the variable set to jar: g:m:jar:1.0 started at the root, g:m:jar:2.0 started in top2",
			rootBody: edgeManaged(m(v("${v}"))), appBody: edgeDeps(m("<type>${env.AVELOXIS_OPEN_TYPE}</type>")),
			more:  map[string]string{".mvn/maven.config": "-Dv=1.0\n", "top2/pom.xml": top2, "top2/.mvn/maven.config": "-Dv=2.0\n"},
			entry: "g:m@1.0", kept: true, reason: model.VersionReasonValueNotRead},
		// Decided: no build of the repository gives these the entry.
		{name: "a nearer entry with no version stands before it", maven: "refused: 'dependencies.dependency.version' for g:m:jar is missing",
			rootBody: edgeManaged(m(v("4"))), appBody: edgeManaged(m("")) + edgeDeps(m("")),
			entry: "g:m@4", reason: model.VersionReasonValueNotRead},
		{name: "a nearer entry at a version that is a value of the machine stands before it", maven: "g:m:jar:5 [compile] with the variable set to 5; unset, refused: must be a valid version but is '${env.AVELOXIS_OPEN_V}'",
			rootBody: edgeManaged(m(v("4"))), appBody: edgeManaged(m(v("${env.AVELOXIS_OPEN_V}"))) + edgeDeps(m("")),
			entry: "g:m@4", reason: model.VersionReasonValueNotRead},
		// The default build takes the profile's declaration, at 2: the
		// build the reader reads. (Started with the profile turned off by
		// hand, -P !p, Maven gives the entry's 4.)
		{name: "a profile of the default build declares it with a version", maven: "g:m:jar:2 [compile]",
			rootBody: edgeManaged(m(v("4"))), appBody: edgeDeps(m("")) + profile(onByDefault, edgeDeps(m(v("2")))),
			entry: "g:m@4", reason: model.VersionReasonProfileManaged},
		{name: "the declaration asks for another kind", maven: "refused: 'dependencies.dependency.version' for g:m:test-jar is missing",
			rootBody: edgeManaged(m(v("4"))), appBody: edgeDeps(m("<type>test-jar</type>")),
			entry: "g:m@4"},
		{name: "nothing declares it", maven: "no dependency",
			rootBody: edgeManaged(m(v("4"))), entry: "g:m@4"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, res := readTree(t, nil, openTree(c.rootBody, c.appBody, c.more))
			if len(res.NotWhole) != 0 {
				t.Fatalf("the tree is not read whole: %+v (the fixture moved)", res.NotWhole)
			}
			if c.appBody != "" {
				var row *model.LibyearDep
				for i, d := range res.Kept {
					if d.ManifestPath == "app/pom.xml" && d.Name == "g:m" && !d.ManagedEntry && row == nil {
						row = &res.Kept[i]
					}
				}
				if row == nil || row.Version != "" || row.VersionReason != c.reason {
					t.Fatalf("app's declaration is %+v; want no version, reason %q (the fixture moved)", row, c.reason)
				}
			}
			entry := "pom.xml " + c.entry
			kept, unused := names(res.Kept), names(res.Unused)
			if got := has(kept, entry); got != c.kept {
				t.Errorf("the entry kept = %v, want %v; kept %v (Maven: %s)", got, c.kept, kept, c.maven)
			}
			if got := has(unused, entry); got == c.kept {
				t.Errorf("the entry noted as unused = %v, want %v; unused %v (Maven: %s)", got, !c.kept, unused, c.maven)
			}
		})
	}
}

// A dependency whose own entry holds it takes no other entry, also where
// the reason its row carries is one an earlier dependency of the pom left:
// here g:x, managed at a version that is a value of the machine, is
// declared before g:m, whose nearer entry writes no version. Both rows say
// value_not_read, and the root's entries for both are still noted. (Maven
// 3.10.3 refuses the pom for g:m: "'dependencies.dependency.version' for
// g:m:jar is missing".)
func TestADependencyItsOwnEntryHoldsTakesNoOtherAfterAnotherLeftAReason(t *testing.T) {
	m := func(inner string) string { return edgeDep("g", "m", inner) }
	x := func(inner string) string { return edgeDep("g", "x", inner) }
	_, res := readTree(t, nil, openTree(
		edgeManaged(m("<version>4</version>"), x("<version>4</version>")),
		edgeManaged(x("<version>${env.AVELOXIS_OPEN_V}</version>"), m(""))+edgeDeps(x(""), m("")), nil))
	if len(res.NotWhole) != 0 {
		t.Fatalf("the tree is not read whole: %+v (the fixture moved)", res.NotWhole)
	}
	rows := 0
	for _, d := range res.Kept {
		if d.ManifestPath == "app/pom.xml" && !d.ManagedEntry {
			rows++
			if d.Version != "" || d.VersionReason != model.VersionReasonValueNotRead {
				t.Fatalf("app's dependency %+v; want no version, value_not_read (the fixture moved)", d)
			}
		}
	}
	if rows != 2 {
		t.Fatalf("%d dependency rows of app, want 2 (the fixture moved)", rows)
	}
	kept, unused := names(res.Kept), names(res.Unused)
	for _, entry := range []string{"pom.xml g:m@4", "pom.xml g:x@4"} {
		if !has(unused, entry) || has(kept, entry) {
			t.Errorf("%s: kept %v, unused %v; want it noted: app's own entry holds the dependency in every build", entry, kept, unused)
		}
	}
}

// The dependency that may yet take an entry is one of the entry's own
// tree. Here a pom of another tree of the same clone (no parent, no
// module of the root's) declares g:m twice over: with a type that is a
// value of the machine, so that it may take any entry of the name, and
// under a profile of the machine that declares it with a version, so that
// it may take its own tree's entry at 4. Neither says anything of the
// root's tree, whose entries of that name and of that version no
// dependency of the root's tree can take.
func TestAnEntryIsStillUnusedWhereTheOpenDeclarationIsInAnotherTree(t *testing.T) {
	m := func(inner string) string { return edgeDep("g", "m", inner) }
	n := func(inner string) string { return edgeDep("g", "n", inner) }
	other := edgeAlone("s2", "other", edgeManaged(m("<version>7</version>"), n("<version>4</version>"))+
		edgeDeps(m("<type>${env.AVELOXIS_OPEN_TYPE}</type>"), n(""))+
		"<profiles><profile><id>p</id><activation><os><family>windows</family></os></activation>"+
		edgeDeps(n("<version>2</version>"))+"</profile></profiles>")
	_, res := readTree(t, nil, openTree(edgeManaged(m("<version>4</version>"), n("<version>4</version>")), "", map[string]string{"elsewhere/pom.xml": other}))
	if len(res.NotWhole) != 0 {
		t.Fatalf("a tree is not read whole: %+v (the fixture moved)", res.NotWhole)
	}
	kept, unused := names(res.Kept), names(res.Unused)
	for _, entry := range []string{"pom.xml g:m@4", "pom.xml g:n@4"} {
		if !has(unused, entry) || has(kept, entry) {
			t.Errorf("%s: kept %v, unused %v; want the root's entry noted: the dependency that may take one of its name is in another tree", entry, kept, unused)
		}
	}
	for _, entry := range []string{"elsewhere/pom.xml g:m@7", "elsewhere/pom.xml g:n@4"} {
		if !has(kept, entry) || has(unused, entry) {
			t.Errorf("%s: kept %v, unused %v; want the other tree's own entry kept, for its own dependency", entry, kept, unused)
		}
	}
}

// An entry that was read would give the dependency ITS version, and no
// other entry of the name is the dependency's: a second module's own entry
// for it, at another version and with no dependency of its own, is still
// noted. (Maven 3.10.3: app has "g:m:jar:4 [compile]", the root's; the
// module other has no dependency.)
func TestOnlyTheEntryTheDependencyWouldTakeIsKept(t *testing.T) {
	m := func(inner string) string { return edgeDep("g", "m", inner) }
	_, res := readTree(t, nil, map[string]string{
		"pom.xml": edgeRoot("s1", []string{"app", "other"}, edgeManaged(m("<version>4</version>"))),
		"app/pom.xml": edgeModule("s1", "app", edgeDeps(m(""))+
			"<profiles><profile><id>p</id><activation><os><family>windows</family></os></activation>"+
			edgeDeps(m("<version>2</version>"))+"</profile></profiles>"),
		"other/pom.xml": edgeModule("s1", "other", edgeManaged(m("<version>7</version>"))),
	})
	if len(res.NotWhole) != 0 {
		t.Fatalf("the tree is not read whole: %+v (the fixture moved)", res.NotWhole)
	}
	kept, unused := names(res.Kept), names(res.Unused)
	if !has(kept, "pom.xml g:m@4") || has(unused, "pom.xml g:m@4") {
		t.Errorf("kept %v, unused %v; want the root's entry kept: app takes it where the profile is off", kept, unused)
	}
	if !has(unused, "other/pom.xml g:m@7") || has(kept, "other/pom.xml g:m@7") {
		t.Errorf("kept %v, unused %v; want the other module's entry noted: no dependency can take it", kept, unused)
	}
}

// Where the builds of the repository give a dependency different versions,
// its row has none, and the entries at the versions they give stay; an
// entry of its name at another version, which no build gives it, is noted.
// Maven 3.10.3, the tree started at the root (-Dv=1.0) and in top2
// (-Dv=2.0): app has "g:m:jar:1.0 [compile]" and "g:m:jar:2.0 [compile]";
// the module other, with its own entry at 7, has no dependency. The same
// with top2 setting nothing for v: there Maven refuses the pom ("must be a
// valid version but is '${v}'"), and the root's build gives 1.0.
func TestTheEntriesTwoBuildsGiveADependencyAreKept(t *testing.T) {
	m := func(inner string) string { return edgeDep("g", "m", inner) }
	agg := func(artifact, module string) string {
		return edgeHead + `<groupId>s1</groupId><artifactId>` + artifact + `</artifactId><version>1.0</version>` + edgePom +
			`<modules><module>` + module + `</module></modules></project>`
	}
	for _, c := range []struct {
		name, config2 string
		kept          []string
	}{
		{"each build sets a version", "-Dv=2.0\n", []string{"par/given1/pom.xml g:m@1.0", "par/given2/pom.xml g:m@2.0"}},
		{"one build sets nothing for it", "-Dw=1\n", []string{"par/given1/pom.xml g:m@1.0"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, res := readTree(t, nil, map[string]string{
				"pom.xml":                agg("root", "par"),
				".mvn/maven.config":      "-Dv=1.0\n",
				"top2/pom.xml":           agg("top2", "../par"),
				"top2/.mvn/maven.config": c.config2,
				"par/pom.xml": edgeHead + `<groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version>` + edgePom +
					`<modules><module>app</module><module>other</module><module>given1</module><module>given2</module></modules>` +
					edgeManaged(m("<version>${v}</version>")) + `</project>`,
				"par/app/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version></parent><artifactId>app</artifactId>` +
					edgeDeps(m("")) + `</project>`,
				// Entries of the name that no dependency of their own
				// module takes: at the versions the builds give app's
				// dependency, and at another.
				"par/given1/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version></parent><artifactId>given1</artifactId>` +
					edgeManaged(m("<version>1.0</version>")) + `</project>`,
				"par/given2/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version></parent><artifactId>given2</artifactId>` +
					edgeManaged(m("<version>2.0</version>")) + `</project>`,
				"par/other/pom.xml": edgeHead + `<parent><groupId>s1</groupId><artifactId>par</artifactId><version>1.0</version></parent><artifactId>other</artifactId>` +
					edgeManaged(m("<version>7</version>")) + `</project>`,
			})
			if len(res.NotWhole) != 0 {
				t.Fatalf("the tree is not read whole: %+v (the fixture moved)", res.NotWhole)
			}
			for _, d := range res.Kept {
				if d.ManifestPath == "par/app/pom.xml" && d.Name == "g:m" && (d.Version != "" || d.VersionReason != model.VersionReasonValueNotRead) {
					t.Fatalf("app's dependency is %+v; want no version: the builds do not agree on one (the fixture moved)", d)
				}
			}
			kept, unused := names(res.Kept), names(res.Unused)
			for _, entry := range []string{"par/given1/pom.xml g:m@1.0", "par/given2/pom.xml g:m@2.0", "par/other/pom.xml g:m@7"} {
				want := false
				for _, k := range c.kept {
					want = want || k == entry
				}
				if has(kept, entry) != want || has(unused, entry) == want {
					t.Errorf("%s: kept = %v, noted as unused = %v; want kept = %v. kept %v, unused %v", entry, has(kept, entry), has(unused, entry), want, kept, unused)
				}
			}
		})
	}
}

// What is held of the versions the builds give the rows of one pom does
// not grow with the builds: one version a row, and as many more in all as
// the pom has rows. A row that would need one more is no longer followed
// version by version, and may take any entry of its name.
func TestTheVersionsHeldForAPomAreBounded(t *testing.T) {
	row := func(version string) stagedRow {
		return stagedRow{dep: model.LibyearDep{Name: "g:m", Version: version, VersionSource: SourceManaged}}
	}
	var fold mvnRootsFold
	// Two rows, so two versions to spare: the first row is given five.
	for _, v := range []string{"1", "2", "2", "3", "1"} {
		fold.takeIn([]stagedRow{row(v), row("9")}, nil)
	}
	if got := fold.take[0]; got.open || !got.gives("1") || !got.gives("2") || !got.gives("3") || got.gives("4") || len(got.more) != 2 {
		t.Fatalf("after three versions: %+v; want the versions 1, 2 and 3 held, each once", got)
	}
	if got := fold.take[1]; got.open || !got.gives("9") || len(got.more) != 0 {
		t.Fatalf("the row every build gives 9: %+v; want that one version", got)
	}
	fold.takeIn([]stagedRow{row("4"), row("9")}, nil)
	if got := fold.take[0]; !got.open {
		t.Errorf("after a fourth version, with nothing to spare: %+v; want it open to any entry of its name", got)
	}
	// A reading that says which entry manages a row is not known makes it
	// open, whatever was held; one that says nothing changes nothing.
	fold = mvnRootsFold{}
	fold.takeIn([]stagedRow{row("1"), row("1"), {dep: model.LibyearDep{Name: "g:n"}}}, nil)
	fold.takeIn([]stagedRow{{dep: model.LibyearDep{Name: "g:m"}}, {dep: model.LibyearDep{Name: "g:m"}}, {dep: model.LibyearDep{Name: "g:n"}}},
		map[int]mvnTake{0: {open: true}, 2: {version: "5", has: true}})
	if got := fold.take[0]; !got.open {
		t.Errorf("a row one reading cannot place: %+v; want it open", got)
	}
	if got := fold.take[1]; got.open || !got.gives("1") || len(got.more) != 0 {
		t.Errorf("a row one reading gives 1 and another says nothing of: %+v; want the version 1", got)
	}
	if got := fold.take[2]; got.open || !got.gives("5") {
		t.Errorf("a row a reading would give 5: %+v; want the version 5", got)
	}
	// An entry of dependencyManagement is no dependency, and a row with no
	// name is no row: neither takes anything, whatever a reading recorded
	// at its place, and neither uses what the pom has to spare.
	fold = mvnRootsFold{}
	entry := func(version string) stagedRow {
		return stagedRow{dep: model.LibyearDep{Name: "g:m", Version: version, VersionSource: SourceManaged, ManagedEntry: true}}
	}
	unnamed := func(version string) stagedRow {
		r := row(version)
		r.none = true
		return r
	}
	for _, v := range []string{"1", "2", "3"} {
		fold.takeIn([]stagedRow{entry(v), unnamed(v), entry(""), row(v)}, map[int]mvnTake{2: {open: true}})
	}
	for i := 0; i < 3; i++ {
		if got := fold.take[i]; got.open || got.has {
			t.Errorf("row %d, no dependency: %+v; want nothing held", i, got)
		}
	}
	if got := fold.take[3]; got.open || !got.gives("1") || !got.gives("2") || !got.gives("3") {
		t.Errorf("the dependency beside them: %+v; want its three versions held, the spare versions of the pom being its own", got)
	}
}

// What is kept of a pom's rows is kept only for a dependency that leaves
// with no version: a row with a version is its own evidence (an entry at
// that version is the row's, SettleMavenManaged), an entry of
// dependencyManagement is no dependency, and a row that is no row (its
// name could not be made out, or a profile's declaration stands in its
// place) takes nothing. A second reading of the pom takes the place of
// the first.
func TestOnlyADependencyLeftWithNoVersionIsNotedAsOneThatMayTakeAnEntry(t *testing.T) {
	tr := &pomTree{}
	m := &pomModel{path: filepath.Join("clone", "app", "..", "app", "pom.xml")}
	path := filepath.Join("clone", "app", "pom.xml")
	dep := func(name, version string) stagedRow {
		return stagedRow{dep: model.LibyearDep{Name: name, Version: version}}
	}
	entry := dep("g:entry", "")
	entry.dep.ManagedEntry = true
	unnamed, dropped := dep("g:unnamed", ""), dep("g:dropped", "")
	unnamed.none, dropped.dropped = true, true
	rows := []stagedRow{dep("g:open", ""), dep("g:versions", ""), dep("g:has-a-version", "1"), entry, unnamed, dropped, dep("g:nothing", "")}
	takes := []mvnTake{{open: true}, {version: "1", has: true, more: []string{"2"}}, {version: "1", has: true}, {open: true}, {open: true}, {open: true}, {}}
	tr.noteTakes(m, rows, func(i int) mvnTake { return takes[i] })
	got := tr.mayTake[path]
	if got == nil {
		t.Fatalf("nothing noted for %s; noted: %v", path, tr.mayTake)
	}
	if want := map[string]bool{"g:open": true}; !reflect.DeepEqual(got.open, want) {
		t.Errorf("may take any entry of its name: %v, want %v", got.open, want)
	}
	if want := map[string]map[string]bool{"g:versions": {"1": true, "2": true}}; !reflect.DeepEqual(got.versions, want) {
		t.Errorf("may take an entry at a version: %v, want %v", got.versions, want)
	}
	tr.noteTakes(m, rows[2:], func(i int) mvnTake { return takes[i+2] })
	if _, still := tr.mayTake[path]; still {
		t.Errorf("a second reading that leaves nothing to take left the first reading's record: %+v", tr.mayTake[path])
	}
}
