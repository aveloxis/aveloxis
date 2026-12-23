// SPDX-FileCopyrightText: 2026 Sean Goggins, University of Missouri, Derek Howard
// SPDX-License-Identifier: MIT

package manifest

import (
	"testing"

	"github.com/aveloxis/aveloxis/internal/model"
)

// An <os><family> is the building machine's, whatever it names. Maven
// knows eleven family names, and matches any OTHER text as a part of the
// machine's os.name: Maven 3.10.3 on macOS (os.name "Mac OS X"), a profile
// that sets <v>2.0</v> over the pom's <v>1.0</v>, the dependency at ${v}:
//
//	<family>os x</family>    s1:lib:jar:2.0   (on: a part of the name)
//	<family>!os x</family>   s1:lib:jar:1.0   (off)
//	<family>zzz</family>     off; <family>!zzz</family> on
//	<family>!</family>       s1:lib:jar:1.0   (off)
//	<family></family>        s1:lib:jar:2.0   (on), and so with white space
//	<os></os>                s1:lib:jar:1.0   (off)
//
// So "linux", "solaris" or "aix" hold wherever the name has the text. The
// reader took a family outside the eleven for one that holds on no machine,
// and stored the pom's version (1.0 where Maven gives 2.0 here), or the
// profile's for a negated one. No family is decided: what the profile sets
// is withheld.
func TestNoOSFamilyIsDecided(t *testing.T) {
	for _, family := range []string{"os x", "!os x", "zzz", "ZZZ", "!zzz", "linux", "!", "unix", "Windows", "!mac"} {
		a := pomActivation{machine: true, osFamily: family}
		if got := a.machineTruth(); got != mvnUnknown {
			t.Errorf("<os><family>%s</family>: %v, want it not decided", family, got)
		}
	}
	// Beside a <jdk> that is off for every Java that runs Maven, the
	// profile is off whatever the family: every activator must hold.
	if got := (pomActivation{machine: true, osFamily: "os x", hasJDK: true, jdk: "1.4"}).machineTruth(); got != mvnOff {
		t.Errorf("an OS family beside <jdk>1.4</jdk>: %v, want off", got)
	}
	for _, c := range []struct {
		name, os, maven string
	}{
		{"a text that is a part of the name of some system", "<family>os x</family>", "s1:lib:jar:2.0 on macOS"},
		{"the same, negated", "<family>!os x</family>", "s1:lib:jar:1.0 on macOS"},
		{"a text no system has in its name", "<family>zzz</family>", "off on macOS"},
		{"a lone exclamation mark", "<family>!</family>", "s1:lib:jar:1.0"},
		{"an empty family", "<family></family>", "s1:lib:jar:2.0"},
		{"a family of white space", "<family>  </family>", "s1:lib:jar:2.0"},
		{"an empty os element", "", "s1:lib:jar:1.0"},
		{"a family Maven knows", "<family>windows</family>", "off on macOS"},
	} {
		t.Run(c.name, func(t *testing.T) {
			root := writeTree(t, map[string]string{
				"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, ""),
				"lib/pom.xml": edgeModule("s1", "lib", ""),
				"app/pom.xml": edgeModule("s1", "app", "<properties><v>1.0</v></properties>"+
					"<profiles><profile><id>p</id><activation><os>"+c.os+"</os></activation><properties><v>2.0</v></properties></profile></profiles>"+
					edgeDeps(edgeDep("s1", "lib", "<version>${v}</version>"))),
			})
			row := scopeDependency(t, root, "app/pom.xml", "s1:lib")
			if row.Version != "" || row.VersionReason != model.VersionReasonProfileNotDetermined {
				t.Errorf("version %q, reason %q; want it withheld as profile_not_determined (Maven: %s)", row.Version, row.VersionReason, c.maven)
			}
		})
	}
}

// The scope a family's profile would change is not applied: the entry says
// test, and a profile of the family "os x" manages the dependency again
// with no scope. Maven 3.10.3 on macOS: "s1:lib:jar:1.0 [compile]". The
// row keeps the scope it writes, and its tree is not read whole.
func TestAScopeAnOSFamilysProfileWouldChangeIsNotApplied(t *testing.T) {
	lib := func(inner string) string { return edgeDep("s1", "lib", inner) }
	_, res := readTree(t, nil, map[string]string{
		"pom.xml":     edgeRoot("s1", []string{"lib", "app"}, ""),
		"lib/pom.xml": edgeModule("s1", "lib", ""),
		"app/pom.xml": edgeModule("s1", "app", edgeManaged(lib(scopeV+"<scope>test</scope>"))+
			"<profiles><profile><id>mac</id><activation><os><family>os x</family></os></activation>"+edgeManaged(lib(scopeV))+"</profile></profiles>"+
			edgeDeps(lib(""))),
	})
	found := false
	for _, d := range res.Kept {
		if d.ManifestPath == "app/pom.xml" && d.Name == "s1:lib" && !d.ManagedEntry {
			found = true
			if d.Type != model.ScopeRuntime {
				t.Errorf("scope %q; want the scope it writes (Maven on macOS: [compile])", d.Type)
			}
		}
	}
	if !found {
		t.Fatalf("no row for s1:lib in app: %+v", res.Kept)
	}
	if len(res.NotWhole) != 1 || res.NotWhole[0].Reason != "a profile's activation depends on the machine that builds" {
		t.Errorf("not whole: %+v; want the tree named with the machine's reason", res.NotWhole)
	}
}
