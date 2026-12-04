// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import "testing"

// TestTheTextReaderOfAPomReadsADependencysOwnCoordinates pins the reader of
// a pom that is not well-formed XML (parsePomVersions; the stages read every
// other) to the rule the staged scanner follows since 0.29.309 (pomChildTexts):
// a dependency's coordinates are its own DIRECT children. Before, the first
// <groupId> and <artifactId> anywhere in the block were taken, so an
// <exclusions> written before the coordinates made a row of the EXCLUDED
// package at the dependency's version (SR-6: a package identity the pom does
// not declare), and the real dependency was missing. Maven reads the
// dependency's own elements whatever order they are written in (probe W1 of
// the whole-chunk review, Maven 3.10.0).
func TestTheTextReaderOfAPomReadsADependencysOwnCoordinates(t *testing.T) {
	// The trailing unclosed element makes the file not well-formed, which is
	// the only kind this reader is given in production.
	const broken = "<unclosed>"
	cases := []struct {
		name, pom       string
		want            string // name@version of the one row
		wantType        string
		wantManaged     bool
		wantImport      bool
		notWantedPrefix string
	}{
		{
			name: "exclusions before the coordinates",
			pom: `<project><dependencies><dependency>
  <exclusions><exclusion><groupId>x</groupId><artifactId>y</artifactId></exclusion></exclusions>
  <groupId>g</groupId><artifactId>m</artifactId><version>1.0</version>
</dependency></dependencies></project>` + broken,
			want: "g:m@1.0", wantType: "runtime", notWantedPrefix: "x:y",
		},
		{
			name: "the excluded package's scope is not the dependency's",
			pom: `<project><dependencies><dependency>
  <exclusions><exclusion><groupId>x</groupId><artifactId>y</artifactId><scope>test</scope></exclusion></exclusions>
  <groupId>g</groupId><artifactId>m</artifactId><version>1.0</version>
</dependency></dependencies></project>` + broken,
			want: "g:m@1.0", wantType: "runtime", notWantedPrefix: "x:y",
		},
		{
			name: "a managed import with its exclusions first",
			pom: `<project><dependencyManagement><dependencies><dependency>
  <exclusions><exclusion><groupId>x</groupId><artifactId>y</artifactId></exclusion></exclusions>
  <groupId>t</groupId><artifactId>bom</artifactId><version>2.0</version><type>pom</type><scope>import</scope>
</dependency></dependencies></dependencyManagement></project>` + broken,
			want: "t:bom@2.0", wantManaged: true, wantImport: true, notWantedPrefix: "x:y",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			deps, _ := parsePomVersions(c.pom, pomProfileEnv{})
			if len(deps) != 1 {
				t.Fatalf("rows %+v; want exactly one row, %s", deps, c.want)
			}
			d := deps[0]
			if got := d.Name + "@" + d.Version; got != c.want {
				t.Fatalf("row %q; want %q (the dependency's own coordinates, not its exclusion's)", got, c.want)
			}
			if len(d.Name) >= len(c.notWantedPrefix) && d.Name[:len(c.notWantedPrefix)] == c.notWantedPrefix {
				t.Fatalf("a row of the excluded package %q", d.Name)
			}
			if c.wantType != "" && d.Type != c.wantType {
				t.Errorf("scope %q; want %q", d.Type, c.wantType)
			}
			if d.ManagedEntry != c.wantManaged || d.BOMImport != c.wantImport {
				t.Errorf("managed %v import %v; want %v %v", d.ManagedEntry, d.BOMImport, c.wantManaged, c.wantImport)
			}
		})
	}
}
