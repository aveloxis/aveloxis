// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"path/filepath"
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// A profile of an imported BOM with a <file> activator. Where the BOM is a
// module of the build, Maven decides the activator in the BOM's own
// directory (Maven 3.10.3, `mvn -o -X test-compile`, app imports the
// module bom and declares s1:lib with no version):
//
//	the profile alone manages lib at 1.0, <missing>nope</missing>             s1:lib:jar:1.0
//	the same with <exists>${basedir}/marker</exists>, the marker in bom/      s1:lib:jar:1.0
//	the BOM manages 1.0, the profile (<exists>marker</exists>, there) 2.0     s1:lib:jar:2.0
//	the profile alone manages it, <exists>${basedir}/marker</exists>, none    refused: the version is missing
//
// The reader took the activator of every imported pom for one that does
// not hold (a pom from a package repository has no directory), and stored
// 1.0 in the third. For a BOM that is a file of the repository the
// activator is not decided here: what its profile manages is withheld.
// For a BOM from a package repository it does not hold, as before (Maven:
// the version is missing).
func TestAFileActivatorOfAnImportedBOMOfTheBuildIsNotDecided(t *testing.T) {
	lib := func(version string) string {
		return edgeManaged(edgeDep("s1", "lib", "<version>"+version+"</version>"))
	}
	profile := func(file, body string) string {
		return "<profiles><profile><id>bp</id><activation><file>" + file + "</file></activation>" + body + "</profile></profiles>"
	}
	for _, c := range []struct {
		name, maven, bom string
		marker           bool
	}{
		{"the profile alone manages it, by a file that is missing", "s1:lib:jar:1.0",
			profile("<missing>nope</missing>", lib("1.0")), false},
		{"the profile alone manages it, by a file of the BOM's directory that is there", "s1:lib:jar:1.0",
			profile("<exists>${basedir}/marker</exists>", lib("1.0")), true},
		{"the profile manages it again at another version", "s1:lib:jar:2.0",
			lib("1.0") + profile("<exists>marker</exists>", lib("2.0")), true},
		{"the profile alone manages it, by a file that is not there", "refused: 'dependencies.dependency.version' for s1:lib:jar is missing",
			profile("<exists>${basedir}/marker</exists>", lib("1.0")), false},
	} {
		t.Run(c.name, func(t *testing.T) {
			files := map[string]string{
				"pom.xml":     edgeRoot("s1", []string{"lib", "bom", "app"}, ""),
				"lib/pom.xml": edgeModule("s1", "lib", ""),
				"bom/pom.xml": edgeAlone("s1", "bom", edgePom+c.bom),
				"app/pom.xml": edgeModule("s1", "app", edgeManaged(edgeDep("s1", "bom", edgeImport))+edgeDeps(edgeDep("s1", "lib", ""))),
			}
			if c.marker {
				files["bom/marker"] = "x"
			}
			root := writeTree(t, files)
			row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
			if row.Version != "" || row.VersionReason != model.VersionReasonProfileNotDetermined {
				t.Errorf("version %q, reason %q; want it withheld as profile_not_determined (Maven: %s)", row.Version, row.VersionReason, c.maven)
			}
		})
	}
}

// The same profile in a BOM that comes from a package repository: it has
// no directory, and its <file> activator does not hold. Maven 3.10.3, the
// BOM installed in its local repository, <missing>nope</missing>:
// "'dependencies.dependency.version' for s1:lib:jar is missing". The BOM's
// own entry stands.
func TestAFileActivatorOfAnImportedBOMFromARepositoryDoesNotHold(t *testing.T) {
	pom, err := ParseRemotePom(edgeHead + `<groupId>far</groupId><artifactId>rbom</artifactId><version>1.0</version><packaging>pom</packaging>` +
		edgeManaged(edgeDep("s1", "lib", "<version>1.0</version>")) +
		`<profiles><profile><id>bp</id><activation><file><missing>nope</missing></file></activation>` +
		edgeManaged(edgeDep("s1", "lib", "<version>2.0</version>")) + `</profile></profiles></project>`)
	if err != nil {
		t.Fatal(err)
	}
	root := writeTree(t, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, ""),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeManaged(edgeDep("far", "rbom", edgeImport))+edgeDeps(edgeDep("s1", "lib", ""))),
	})
	w := NewWalk(root, nil)
	w.SetPomSource(&fakePoms{poms: map[string]*RemotePom{"far:rbom:1.0": pom}})
	for _, d := range w.Read(filepath.Join(root, "app", "pom.xml"), Options{}).Deps {
		if d.Name == "s1:lib" && !d.ManagedEntry {
			if d.Version != "1.0" || d.VersionReason != "" {
				t.Errorf("version %q, reason %q; want the BOM's own 1.0: the profile's activator does not hold", d.Version, d.VersionReason)
			}
			return
		}
	}
	t.Error("no row for s1:lib")
}

// A <file> activator that names no file activates nothing, in an imported
// BOM of the build as anywhere: it is decided, and off. Maven 3.10.3, a
// module BOM that manages lib at 1.0 and whose profile, with
// <file></file> or <file><exists></exists></file>, manages it at 2.0:
// "s1:lib:jar:1.0". Only an activator that names a file is not decided
// for such a BOM.
func TestAnEmptyFileActivatorOfAnImportedBOMOfTheBuildDoesNotHold(t *testing.T) {
	lib := func(version string) string {
		return edgeManaged(edgeDep("s1", "lib", "<version>"+version+"</version>"))
	}
	for _, file := range []string{"<file></file>", "<file><exists></exists></file>", "<file><missing> </missing></file>"} {
		root := writeTree(t, map[string]string{
			"pom.xml":     edgeRoot("s1", []string{"lib", "bom", "app"}, ""),
			"lib/pom.xml": edgeModule("s1", "lib", ""),
			"bom/pom.xml": edgeAlone("s1", "bom", edgePom+lib("1.0")+
				"<profiles><profile><id>bp</id><activation>"+file+"</activation>"+lib("2.0")+"</profile></profiles>"),
			"app/pom.xml": edgeModule("s1", "app", edgeManaged(edgeDep("s1", "bom", edgeImport))+edgeDeps(edgeDep("s1", "lib", ""))),
		})
		row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
		if row.Version != "1.0" || row.VersionReason != "" {
			t.Errorf("%s: version %q, reason %q; want the BOM's own 1.0 (Maven: s1:lib:jar:1.0)", file, row.Version, row.VersionReason)
		}
	}
}
